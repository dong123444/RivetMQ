package partition

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/dong123444/RivetMQ/internal/apicontract"
	"github.com/dong123444/RivetMQ/internal/auth"
	"github.com/dong123444/RivetMQ/internal/dataquery"
	"github.com/dong123444/RivetMQ/internal/logcodec"
	"github.com/dong123444/RivetMQ/internal/queue"
	"github.com/dong123444/RivetMQ/internal/storage"
	"go.etcd.io/etcd/server/v3/storage/wal/walpb"
	"go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"
	"math"
	"os"
	"path/filepath"
	"reflect"
	"sync"
	"sync/atomic"
	"time"
)

type Transport interface {
	TrySend(storage.Identity, [16]byte, uint64, raftpb.Message) bool
}
type Options struct {
	DataDir                     string
	Identity                    storage.Identity
	PlacementEpoch              uint64
	DataTarget                  queue.ServiceTarget
	ClaimBudget                 *ClaimBudget
	AdmissionLimits             *AdmissionLimits
	PublishBudget               *PublishBudget
	SnapshotBudget              *SnapshotBudget
	Clock                       MonoClock
	TickInterval                time.Duration
	ElectionTick, HeartbeatTick int
	ManualTicks                 bool
	Transport                   Transport
	SnapshotTransport           SnapshotTransport
	PeerBindings                []PeerBinding
	CreationGate                CreationGate
	JoinGate                    ReplicaJoinGate
	AuthGate                    *auth.Gate
	EventSink                   EventSink
	OperationObserver           OperationObserver
	Hook                        storage.Hook
}
type Status struct {
	Enabled, Leader, Ready                                         bool
	FollowingLeader                                                bool
	QuorumKnown                                                    bool
	ResourceBlocked                                                bool
	RunID                                                          [16]byte
	Epoch, LeaderSession, Term, Commit, Applied, PersistedIndex    uint64
	LocalElections, QuorumReadIndex, QuorumTerm                    uint64
	QuorumLeaderSession, QuorumEpoch                               uint64
	QuorumRequestStarted, QuorumRemaining                          time.Duration
	Fault                                                          storage.FaultCode
	ConfState                                                      raftpb.ConfState
	Membership                                                     queue.ReplicaMembershipRecord
	DataTarget                                                     queue.ServiceTarget
	Available, Leased, RetryPending, DLQ, Terminal                 uint64
	Completed, Discarded                                           uint64
	PendingProposals, ActiveTimers, DroppedEvents                  uint64
	PendingBytes, P1PendingEntries, P1PendingBytes                 uint64
	P2PendingEntries, P2PendingBytes, Waiters                      uint64
	ClaimActiveBytes                                               uint64
	ApplyLagBytes, ApplyLagEntries, SnapshotIndex, SnapshotWorkers uint64
	SnapshotMaintenanceStopped                                     bool
	AdmissionRejectReason                                          AdmissionRejectReason
	LastWALSync, LastBodyAppend, LastDBApply                       time.Duration
}
type Outcome struct {
	Result queue.Result
	Err    error
}
type Proposal struct {
	Origin logcodec.Origin
	Done   <-chan Outcome
}

var (
	ErrNotReady            = errors.New("分区尚未就绪")
	ErrNotLeader           = errors.New("当前副本不是Leader")
	ErrNotAdmitted         = errors.New("命令未进入本地Raft接纳点")
	ErrUnknown             = errors.New("提议结果未知")
	ErrTooManyClaimWaiters = errors.New("Claim 等待请求超过资源上限")
	ErrClaimOverloaded     = errors.New("Claim 活动资源预算不足")
	ErrClaimReaderBudget   = errors.Join(ErrClaimOverloaded, errors.New("Claim 读取槽位不足"))
	ErrClaimBytesBudget    = errors.Join(ErrClaimOverloaded, errors.New("Claim 活动字节预算不足"))
	ErrClaimAuthorityBytes = errors.Join(ErrClaimBytesBudget, errors.New("Claim 授权读取字节预算不足"))
	ErrClaimCandidateBytes = errors.Join(ErrClaimBytesBudget, errors.New("Claim 候选读取字节预算不足"))
	ErrClaimBodyBytes      = errors.Join(ErrClaimBytesBudget, errors.New("Claim 正文预留字节预算不足"))
)

type requestKind uint8

const (
	requestPropose requestKind = iota + 1
	requestStep
	requestPeerStep
	requestPeerSnapshotStep
	requestReplicaFacts
	requestPeerUnreachable
	requestTick
	requestCampaign
	requestRead
	requestReadBody
	requestReadBodyAuthorized
	requestSnapshotBuild
	requestSnapshotPublish
	requestSnapshotTransfer
	requestSnapshotCompact
	requestSnapshotReport
	requestCollectBody
	requestRetireSnapshot
	requestPolicyInstall
	requestProposeBatch
	requestProposeSettlementBatch
	requestDataRead
	requestClaim
	requestServiceFence
	requestServiceCapability
	requestServiceCapabilityObservation
	requestServiceRetirementFenceObservation
	requestDataTargetUpdate
	requestReplicaMembership
	requestReplicaMembershipFacts
)

type ownerRequest struct {
	membership            *replicaMembershipRequest
	dataTarget            queue.ServiceTarget
	metaReadIndex         uint64
	kind                  requestKind
	ctx                   context.Context
	epoch                 uint64
	startedAt             time.Duration
	frame                 []byte
	message               *raftpb.Message
	read                  func(queue.ReadView) error
	entryID               queue.EntryID
	bodyID                [16]byte
	generation            [16]byte
	snapshot              *snapshotAttempt
	compactIndex          uint64
	snapshotManifest      storage.SnapshotManifest
	receivedSnapshotMeta  *storage.StateMeta
	snapshotBuild         *SnapshotBuild
	directoryOperation    *storage.DirectoryOperation
	snapshotPeer          uint64
	snapshotSuccess       bool
	peer                  PeerContext
	peerReplicaID         uint64
	policyRequest         PolicyRequest
	policyProof           PolicyProof
	policyGeneration      uint64
	session               auth.Session
	authorized            bool
	query                 dataquery.Query
	dataReadAuthorized    bool
	statusLifecycleEpoch  uint64 // 仅固定管理计数摘要，消息查询不使用此通路。
	serviceReadExecution  *queue.ServiceExecution
	capabilityRead        *serviceCapabilityRead
	retirementRead        *serviceRetirementFenceRead
	retirementFenceTarget *queue.ServiceTarget
	claimRequest          apicontract.ClaimRequest
	settlements           []apicontract.Settlement
	reply                 chan ownerReply
}
type ownerReply struct {
	membershipRecord             queue.ReplicaMembershipRecord
	membershipAppend             ReplicaMembershipAppend
	membershipAppended           bool
	proposal                     Proposal
	serviceFenceProposal         serviceFenceProposal
	serviceCapabilityProposal    serviceCapabilityProposal
	serviceCapabilityObservation ServiceCapabilityObservation
	serviceRetirementObservation ServiceRetirementFenceObservation
	batchProposal                BatchProposal
	body                         []byte
	snapshot                     *SnapshotBuild
	manifest                     storage.SnapshotManifest
	snapshotManifest             storage.SnapshotManifest
	bodyStore                    *storage.BodyStore
	catalog                      *storage.BodyCatalog
	root                         storage.BodyProtection
	committed                    bool
	snapshotRootRetained         bool
	walPrefix                    storage.WALPrefix
	err                          error
	facts                        ReplicaFacts
	dataRead                     DataReadProof
	claimOutcome                 apicontract.ClaimOutcome
	deferred                     bool
	delivered                    bool
}
type pendingProposal struct {
	done                      chan Outcome
	batchDone                 chan BatchOutcome
	ctx                       context.Context
	admissionClass            AdmissionClass
	frameBytes                uint64
	publishBytes              uint64
	publicReservation         bool
	unknownNotified           bool
	claim                     bool
	claimCount                uint64
	claimReservationsReleased bool
	timerKey                  string
	batchFrameBytes           uint64
	stopCancel                func() bool
}
type Runner struct {
	dataTarget                            queue.ServiceTarget // 仅owner读写的当前受信目标
	dataTargetMetaReadIndex               uint64
	lastBody                              time.Duration
	bodyAppendDuration                    time.Duration
	bodyAppendCount                       uint64
	identity                              storage.Identity
	options                               Options
	policyGate                            *PolicyGate
	directory                             *storage.Directory
	log                                   storage.RaftLogStore
	state                                 *storage.StateStore
	body                                  *storage.BodyStore
	catalog                               *storage.BodyCatalog
	node                                  *raft.RawNode
	memory                                *raft.MemoryStorage
	runtime                               *runtimeGuard
	snapshots                             *snapshotRegistry
	snapshotOps                           snapshotBarrierOps
	timers                                *timerEngine
	inbox                                 chan ownerRequest
	done                                  chan struct{}
	ownerQuiesced                         chan struct{}
	stop                                  chan struct{}
	stopOnce                              sync.Once
	published                             atomic.Pointer[Status]
	sequence                              atomic.Uint64
	pending                               map[logcodec.Origin]pendingProposal
	serviceFencePending                   map[logcodec.Origin]pendingServiceFence
	serviceCapabilityPending              map[logcodec.Origin]pendingServiceCapability
	operationSpans                        map[logcodec.Origin]*guardedOperationSpan
	batchPendingBytes                     uint64
	applyLagEntries                       uint64
	applyLagBytes                         uint64
	admissionRejectReason                 AdmissionRejectReason
	batchCancelWake                       chan struct{}
	timerPending                          map[string]logcodec.Origin
	reserved                              uint64
	leaderTerm, session                   uint64
	localElections, electionTermHighwater uint64
	quorumReadIndex, quorumTerm           uint64
	quorumLeaderSession, quorumEpoch      uint64
	quorumRequestStarted                  time.Duration
	genesisPending                        bool
	timerReady                            bool
	resourceBlocked                       bool
	resourceIndex                         uint64
	persisted                             uint64
	events                                chan Event
	eventsStop, eventsDone, watchdogDone  chan struct{}
	dropped                               atomic.Uint64
	closeErr                              error
	lastSync, lastApply                   time.Duration
	snapshotPublishMu                     sync.Mutex
	joinSnapshotBuilding                  atomic.Bool
	snapshotRootsMu                       sync.Mutex
	snapshotRoots                         map[[16]byte]storage.BodyProtection
	snapshotRootManifests                 map[[16]byte]storage.SnapshotManifest
	snapshotGenerationPins                map[[16]byte]int
	snapshotOpsContext                    context.Context
	snapshotOpsCancel                     context.CancelFunc
	snapshotWorkers                       sync.WaitGroup
	snapshotWorkerMu                      sync.Mutex
	snapshotClosing                       bool
	snapshotWorkerCount                   int
	bodyStoreMu                           sync.RWMutex
	bodyReadReleaseHook                   func()
	epochSignalMu                         sync.Mutex
	epochSignal                           chan struct{}
	dataReadWake                          chan struct{}
	dataReads                             map[[16]byte]*pendingDataRead
	dataReadReservations                  map[string]*pendingDataRead
	dataReadSequence                      uint64
	dataReadIOStarted                     atomic.Int64
	serviceReadFenceVersion               uint64
	serviceReadNodeChanges                map[string]uint64
	serviceReadMu                         sync.Mutex
	serviceReads                          map[[16]byte]*serviceReadIO
	serviceReadDone                       chan *serviceReadIO
	serviceReadWorkers                    sync.WaitGroup
	claimWake                             chan struct{}
	claimWaiters                          []*claimWaiter
	claimPending                          map[logcodec.Origin]*pendingClaim
	claimReservations                     map[queue.EntryID]logcodec.Origin
	snapshotAnchor                        walpb.Snapshot
	snapshotRebuildPending                bool
	// snapshotRetiring限制每分区同一时间仅一个退休pass；snapshotRetireMu固定"retireMu→snapshotRootsMu"锁序。
	snapshotRetiring atomic.Bool
	snapshotRetireMu sync.Mutex
	// snapshotRetireStop在遭遇未知/耐久错误时缓存原因并停用本分区维护（绝不Freeze/BlockGC/Runner.fail）。
	snapshotRetireStopMu sync.Mutex
	snapshotRetireStop   error
}

func openRunner(options Options) (*Runner, error) {
	if options.AdmissionLimits != nil {
		limits, err := normalizeAdmissionLimits(*options.AdmissionLimits)
		if err != nil {
			return nil, err
		}
		options.AdmissionLimits = &limits
	}
	if options.Clock == nil {
		options.Clock = &defaultClock{start: time.Now()}
	}
	if options.TickInterval == 0 {
		options.TickInterval = 100 * time.Millisecond
	}
	if options.ElectionTick == 0 {
		options.ElectionTick = 10
	}
	if options.HeartbeatTick == 0 {
		options.HeartbeatTick = 1
	}
	if options.ClaimBudget == nil {
		options.ClaimBudget = NewClaimBudget()
	}
	if options.AdmissionLimits != nil {
		if options.PublishBudget == nil {
			options.PublishBudget = NewPublishBudget()
		}
		if options.SnapshotBudget == nil {
			options.SnapshotBudget = NewSnapshotBudget()
		}
	}
	if options.TickInterval <= 0 || options.ElectionTick <= options.HeartbeatTick || options.HeartbeatTick <= 0 || options.ElectionTick > math.MaxInt/4 || int64(options.TickInterval) > math.MaxInt64/int64(4*options.ElectionTick-2) || options.Clock.Now() < 0 {
		return nil, errors.New("运行选项或单调时钟非法")
	}
	originalHook := options.Hook
	var running *Runner
	var bodyStarted time.Time
	options.Hook = func(point storage.Point) error {
		if point == storage.BeforeBodyAppend {
			bodyStarted = time.Now()
		}
		if point == storage.AfterBodyAppend && running != nil {
			running.lastBody = time.Since(bodyStarted)
			running.bodyAppendDuration += running.lastBody
			running.bodyAppendCount++
		}
		if originalHook != nil {
			return originalHook(point)
		}
		return nil
	}
	res, err := recoverResources(options.DataDir, options.Identity, options.Hook, options.ElectionTick, options.HeartbeatTick)
	if err != nil {
		return nil, err
	}
	initialHardState, _, err := res.memory.InitialState()
	if err != nil {
		return nil, errors.Join(err, closeRecoveryResources(res))
	}
	id := res.directory.Identity()
	if err = validatePeerBindings(id, options.PeerBindings); err != nil {
		return nil, errors.Join(err, closeRecoveryResources(res))
	}
	options.Identity = id
	options.PeerBindings = append([]PeerBinding(nil), options.PeerBindings...)
	transferCtx, transferCancel := context.WithCancel(context.Background())
	roots, rootManifests := res.snapshotRoots, res.snapshotRootManifests
	if roots == nil {
		roots = make(map[[16]byte]storage.BodyProtection)
	}
	if rootManifests == nil {
		rootManifests = make(map[[16]byte]storage.SnapshotManifest)
	}
	r := &Runner{identity: id, options: options, directory: res.directory, log: res.log, state: res.state, body: res.body, catalog: res.catalog, node: res.node, memory: res.memory, inbox: make(chan ownerRequest, 256), done: make(chan struct{}), ownerQuiesced: make(chan struct{}), stop: make(chan struct{}), pending: make(map[logcodec.Origin]pendingProposal), operationSpans: make(map[logcodec.Origin]*guardedOperationSpan), batchCancelWake: make(chan struct{}, 1), claimWake: make(chan struct{}, 1), claimPending: make(map[logcodec.Origin]*pendingClaim), claimReservations: make(map[queue.EntryID]logcodec.Origin), dataReadWake: make(chan struct{}, 1), dataReads: make(map[[16]byte]*pendingDataRead), dataReadReservations: make(map[string]*pendingDataRead), timerPending: make(map[string]logcodec.Origin), events: make(chan Event, 512), eventsStop: make(chan struct{}), eventsDone: make(chan struct{}), watchdogDone: make(chan struct{}), snapshotRoots: roots, snapshotRootManifests: rootManifests, snapshotGenerationPins: make(map[[16]byte]int), snapshotOpsContext: transferCtx, snapshotOpsCancel: transferCancel, epochSignal: make(chan struct{}), snapshotAnchor: res.anchor, electionTermHighwater: initialHardState.Term}
	r.policyGate, err = NewPolicyGate(id.Scope, time.Now)
	if err != nil {
		return nil, errors.Join(err, closeRecoveryResources(res))
	}
	r.serviceReads = make(map[[16]byte]*serviceReadIO)
	r.serviceReadFenceVersion = 1
	r.dataTarget = options.DataTarget
	r.serviceReadDone = make(chan *serviceReadIO, dataReadCapacity)
	r.runtime = newRuntimeGuard(options.Clock, time.Duration(4*options.ElectionTick-2)*options.TickInterval)
	r.snapshots = newSnapshotRegistry()
	running = r
	r.timers = newTimerEngine(options.Clock, id.Scope)
	r.persisted, _ = r.memory.LastIndex()
	meta, err := r.state.Meta()
	if err != nil {
		return nil, errors.Join(err, closeRecoveryResources(res))
	}
	r.runtime.applied(meta.AppliedIndex)
	r.publish()
	go r.snapshotReaper()
	go r.eventLoop()
	go r.watchdog()
	go r.owner()
	return r, nil
}
func (r *Runner) Propose(ctx context.Context, cmd queue.Command) (Proposal, error) {
	seq := r.sequence.Add(1)
	if seq == 0 {
		r.runtime.disable(storage.FaultStopped)
		return Proposal{}, ErrStopped
	}
	frame, err := logcodec.Encode(logcodec.Frame{Kind: logcodec.KindCommand, Scope: r.identity.Scope, Origin: logcodec.Origin{ReplicaID: r.identity.ReplicaID, RunID: r.directory.RunID(), Sequence: seq}, Command: &cmd})
	if err != nil {
		return Proposal{}, errors.Join(ErrNotAdmitted, err)
	}
	reply, err := r.call(ownerRequest{kind: requestPropose, ctx: ctx, frame: frame})
	return reply.proposal, err
}
func (r *Runner) Step(ctx context.Context, message raftpb.Message) error {
	if r != nil && r.identity.Join != nil {
		return ErrPeerRejected
	}
	if message.Type == raftpb.MsgProp {
		return ErrNotAdmitted
	}
	if message.Type == raftpb.MsgSnap {
		return errors.Join(ErrSnapshotTransferUnsupported, &storage.Fault{Code: storage.FaultUnsupported})
	}
	copy, err := cloneMessage(message)
	if err != nil {
		return err
	}
	_, err = r.call(ownerRequest{kind: requestStep, ctx: ctx, message: &copy})
	return err
}
func (r *Runner) Tick(ctx context.Context) error {
	_, err := r.call(ownerRequest{kind: requestTick, ctx: ctx})
	return err
}
func (r *Runner) Campaign(ctx context.Context) error {
	_, err := r.call(ownerRequest{kind: requestCampaign, ctx: ctx})
	return err
}
func (r *Runner) Status() Status {
	if s := r.published.Load(); s != nil {
		result := *s
		result.ConfState = cloneConfState(s.ConfState)
		result.Membership = s.Membership.Clone()
		result.Enabled = r.runtime.enabled.Load()
		result.Epoch = r.runtime.epoch()
		result.Fault = r.runtime.code()
		result.DroppedEvents = r.dropped.Load()
		if !result.Enabled {
			result.Ready = false
		}
		refreshQuorumStatus(&result, r.options.Clock.Now())
		return result
	}
	return Status{}
}

func refreshQuorumStatus(status *Status, now time.Duration) {
	status.QuorumKnown = false
	status.QuorumRemaining = 0
	if status.QuorumReadIndex == 0 || !status.Enabled || !status.Ready || !status.Leader || status.Epoch != status.QuorumEpoch || status.Term != status.QuorumTerm || status.LeaderSession == 0 || status.LeaderSession != status.QuorumLeaderSession || now < status.QuorumRequestStarted {
		return
	}
	age := now - status.QuorumRequestStarted
	if age < 0 || age >= 5*time.Second {
		return
	}
	status.QuorumRemaining = 5*time.Second - age
	status.QuorumKnown = status.QuorumRemaining > 0 && status.QuorumRemaining <= 5*time.Second
}

// ResourceStatus 返回 owner 最近发布的资源快照，不执行 I/O。
func (r *Runner) ResourceStatus() ResourceStatus {
	return ResourceStatus(r.Status())
}
func (r *Runner) Read(ctx context.Context, fn func(queue.ReadView) error) error {
	_, err := r.call(ownerRequest{kind: requestRead, ctx: ctx, read: fn})
	return err
}
func (r *Runner) ReadBody(ctx context.Context, id queue.EntryID) ([]byte, error) {
	reply, err := r.call(ownerRequest{kind: requestReadBody, ctx: ctx, entryID: id})
	return reply.body, err
}
func (r *Runner) Close(ctx context.Context) error {
	r.runtime.disable(storage.FaultStopped)
	r.stopOnce.Do(func() { close(r.stop) })
	select {
	case <-r.done:
		return r.closeErr
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (r *Runner) call(request ownerRequest) (ownerReply, error) {
	if request.ctx == nil {
		return ownerReply{}, errors.New("请求context不能为空")
	}
	if !r.runtime.enabled.Load() {
		return ownerReply{}, ErrStopped
	}
	if err := request.ctx.Err(); err != nil {
		return ownerReply{}, errors.Join(ErrNotAdmitted, err)
	}
	if request.kind != requestPeerStep && request.kind != requestPeerUnreachable || request.epoch == 0 {
		request.epoch = r.runtime.epoch()
	}
	request.reply = make(chan ownerReply, 1)
	select {
	case r.inbox <- request:
	default:
		return ownerReply{}, ErrNotAdmitted
	}
	select {
	case reply := <-request.reply:
		return reply, reply.err
	case <-request.ctx.Done():
		if request.kind == requestPropose || request.kind == requestServiceFence || request.kind == requestServiceCapability || request.kind == requestReplicaMembership {
			return ownerReply{}, errors.Join(ErrUnknown, request.ctx.Err())
		}
		return ownerReply{}, request.ctx.Err()
	case <-r.done:
		if request.kind == requestPropose || request.kind == requestServiceFence || request.kind == requestServiceCapability || request.kind == requestReplicaMembership {
			return ownerReply{}, errors.Join(ErrUnknown, ErrStopped)
		}
		return ownerReply{}, ErrStopped
	}
}

// callSynchronous在请求入队后等待owner实际答复；调用者取消只能取消尚未接纳的请求。
func (r *Runner) callSynchronous(request ownerRequest) (ownerReply, error) {
	if request.ctx == nil {
		return ownerReply{}, errors.New("请求context不能为空")
	}
	if !r.runtime.enabled.Load() {
		return ownerReply{}, ErrStopped
	}
	if err := request.ctx.Err(); err != nil {
		return ownerReply{}, err
	}
	if request.epoch == 0 {
		request.epoch = r.runtime.epoch()
	}
	r.epochSignalMu.Lock()
	if request.epoch != r.runtime.epoch() {
		r.epochSignalMu.Unlock()
		return ownerReply{}, ErrStopped
	}
	epochChanged := r.epochSignal
	r.epochSignalMu.Unlock()
	if request.kind == requestStep || request.kind == requestPeerSnapshotStep {
		// MsgSnap触发的incoming安装会推进epoch；该Step必须等owner安装并真实答复。
		epochChanged = nil
	}
	request.reply = make(chan ownerReply, 1)
	select {
	case r.inbox <- request:
	default:
		return ownerReply{}, ErrNotAdmitted
	}
	select {
	case reply := <-request.reply:
		return reply, reply.err
	case <-r.ownerQuiesced:
		select {
		case reply := <-request.reply:
			return reply, reply.err
		default:
			return ownerReply{}, ErrStopped
		}
	case <-epochChanged:
		select {
		case reply := <-request.reply:
			return reply, reply.err
		default:
			return ownerReply{}, ErrStopped
		}
	}
}

func (r *Runner) advanceSnapshotEpoch(epoch uint64) (uint64, error) {
	r.epochSignalMu.Lock()
	defer r.epochSignalMu.Unlock()
	// 当前调用来自 owner，旧 epoch 的批次在后续安装 I/O 开始前先收敛。
	r.abandonServiceFencePending()
	r.abandonBatchPending()
	next, err := r.runtime.advance(epoch)
	if err != nil {
		return 0, err
	}
	close(r.epochSignal)
	r.epochSignal = make(chan struct{})
	r.notifyDataReadOwner()
	r.signalClaimWake()
	return next, nil
}

func (r *Runner) cancelSnapshotBuilds(epoch uint64) error {
	r.snapshots.mu.Lock()
	builds := make([]*SnapshotBuild, 0, len(r.snapshots.builds))
	for build := range r.snapshots.builds {
		if build.epoch == epoch {
			builds = append(builds, build)
		}
	}
	r.snapshots.mu.Unlock()
	var closeErr error
	for _, build := range builds {
		if build.epoch == epoch {
			closeErr = errors.Join(closeErr, build.Close())
		}
	}
	// epoch已推进，旧publish的queued owner请求会退出；此锁等到Rollback、pin释放和Publish收尾都实际结束。
	r.snapshotPublishMu.Lock()
	r.snapshotPublishMu.Unlock()
	return closeErr
}

func (r *Runner) owner() {
	defer func() {
		// 原生读取及全部pin/句柄收尾真实结束之前，不关闭存储或释放目录锁。
		r.closeServiceReads()
		r.invalidateDataReads(ErrStopped, true)
		for {
			select {
			case request := <-r.inbox:
				if request.kind == requestDataRead || request.kind == requestReadBody || request.kind == requestReadBodyAuthorized {
					replyOwner(request, ownerReply{err: ErrStopped})
				}
			default:
				goto dataReadInboxDrained
			}
		}
	dataReadInboxDrained:
		// owner已退出同步存储路径；在真正关闭通知前收敛所有批次等待者。
		r.abandonServiceFencePending()
		r.abandonBatchPending()
		r.closeClaimOwner()
		close(r.ownerQuiesced)
		r.runtime.disable(storage.FaultStopped)
		r.stopOnce.Do(func() { close(r.stop) })
		r.snapshotWorkerMu.Lock()
		r.snapshotClosing = true
		r.snapshotOpsCancel()
		r.snapshotWorkerMu.Unlock()
		// Reaper先取消每个build的ctx，再等其真实退出；Publish被ownerQuiesced唤醒后可完成收尾。
		r.snapshotPublishMu.Lock()
		r.snapshotPublishMu.Unlock()
		r.snapshotWorkers.Wait()
		r.endAllObservedOperations(ObserveUnknown)
		r.releaseAllPendingAtClose()
		close(r.eventsStop)
		<-r.eventsDone
		<-r.watchdogDone
		<-r.snapshots.done
		buildErr := r.snapshotCloseError()
		resources := &recoveryResources{directory: r.directory, log: r.log, state: r.state, body: r.body}
		if buildErr != nil {
			resources.directory = nil
		}
		r.closeErr = errors.Join(buildErr, closeRecoveryResources(resources))
		close(r.done)
	}()
	var ticks <-chan time.Time
	var ticker *time.Ticker
	if !r.options.ManualTicks {
		ticker = time.NewTicker(r.options.TickInterval)
		ticks = ticker.C
		defer ticker.Stop()
	}
	for {
		select {
		case <-r.stop:
			return
		case request := <-r.inbox:
			if request.kind != requestDataRead && request.epoch != r.runtime.epoch() {
				replyOwner(request, ownerReply{err: ErrStopped})
				continue
			}
			if request.kind != requestDataRead && !r.runtime.enabled.Load() {
				replyOwner(request, ownerReply{err: ErrStopped})
				continue
			}
			reply := r.handle(request)
			if (reply.err == nil || reply.membershipAppended || request.kind == requestDataRead) && request.kind != requestCollectBody && request.kind != requestRetireSnapshot {
				if err := r.drainReady(); err != nil {
					r.fail(err)
					r.abandonServiceFencePending()
					r.abandonBatchPending()
					r.abandonClaimPending(ErrUnknown)
					reply.err = err
				}
			}
			if request.kind == requestTick && reply.err == nil {
				if err := r.proposeTimers(); err != nil {
					r.fail(err)
					r.abandonServiceFencePending()
					r.abandonBatchPending()
					r.abandonClaimPending(ErrUnknown)
					reply.err = err
				}
				if reply.err == nil {
					if err := r.drainReady(); err != nil {
						r.fail(err)
						r.abandonServiceFencePending()
						r.abandonBatchPending()
						r.abandonClaimPending(ErrUnknown)
						reply.err = err
					}
				}
			}
			if r.runtime.enabled.Load() {
				r.processClaimWaiters()
			}
			if !r.runtime.enabled.Load() {
				r.abandonServiceFencePending()
				r.abandonBatchPending()
			} else {
				r.completeCanceledServiceFences()
				r.completeCanceledBatches()
			}
			r.publish()
			if (reply.membershipAppended || request.kind == requestServiceCapability && reply.serviceCapabilityProposal.origin.Sequence != 0 || request.kind == requestServiceFence && reply.serviceFenceProposal.Origin.Sequence != 0 || request.kind == requestPropose && reply.proposal.Origin.Sequence != 0 || (request.kind == requestProposeBatch || request.kind == requestProposeSettlementBatch) && reply.batchProposal.Origin.Sequence != 0) && reply.err != nil {
				reply.err = errors.Join(ErrUnknown, reply.err)
			}
			if !reply.deferred && !reply.delivered {
				replyOwner(request, reply)
			}
		case <-r.dataReadWake:
			r.processDataReadWake()
			r.completeDataReads()
		case read := <-r.serviceReadDone:
			r.completeServiceReadIO(read)
			if r.runtime.enabled.Load() {
				if err := r.drainReady(); err != nil {
					r.fail(err)
					r.abandonServiceFencePending()
					r.abandonBatchPending()
					r.abandonClaimPending(ErrUnknown)
				}
			}
			r.publish()
		case <-r.batchCancelWake:
			if !r.runtime.enabled.Load() {
				r.abandonServiceFencePending()
				r.abandonBatchPending()
			} else {
				r.completeCanceledServiceFences()
				r.completeCanceledBatches()
			}
			r.publish()
		case <-r.claimWake:
			r.processClaimWake()
			r.publish()
		case <-ticks:
			if !r.runtime.enabled.Load() {
				continue
			}
			if err := r.runtime.run(r.runtime.epoch(), func() error { r.node.Tick(); return nil }); err != nil {
				continue
			}
			if err := r.drainReady(); err != nil {
				r.fail(err)
				r.abandonServiceFencePending()
				r.abandonBatchPending()
				r.abandonClaimPending(ErrUnknown)
			} else if err = r.proposeTimers(); err != nil {
				r.fail(err)
				r.abandonServiceFencePending()
				r.abandonBatchPending()
				r.abandonClaimPending(ErrUnknown)
			} else if err = r.drainReady(); err != nil {
				r.fail(err)
				r.abandonServiceFencePending()
				r.abandonBatchPending()
				r.abandonClaimPending(ErrUnknown)
			}
			if r.runtime.enabled.Load() {
				r.completeCanceledServiceFences()
				r.completeCanceledBatches()
				r.processClaimWaiters()
			}
			r.publish()
		}
	}
}
func replyOwner(request ownerRequest, reply ownerReply) {
	select {
	case request.reply <- reply:
	default:
	}
}
func (r *Runner) handle(request ownerRequest) ownerReply {
	if request.ctx.Err() != nil {
		return ownerReply{err: errors.Join(ErrNotAdmitted, request.ctx.Err())}
	}
	epoch := request.epoch
	if err := r.runtime.run(epoch, func() error { return nil }); err != nil {
		return ownerReply{err: err}
	}
	switch request.kind {
	case requestReplicaMembershipFacts:
		return r.captureReplicaMembershipFacts(request)
	case requestReplicaMembership:
		return r.admitReplicaMembership(request)
	case requestDataTargetUpdate:
		return ownerReply{err: r.updateDataTarget(request)}
	case requestServiceFence:
		p, err := r.admitServiceFence(request)
		return ownerReply{serviceFenceProposal: p, err: err}
	case requestServiceCapability:
		p, err := r.admitServiceCapability(request)
		return ownerReply{serviceCapabilityProposal: p, err: err}
	case requestServiceCapabilityObservation:
		return r.beginServiceCapabilityObservation(request)
	case requestServiceRetirementFenceObservation:
		return r.beginServiceRetirementFenceObservation(request)
	case requestPropose:
		p, err := r.admit(request.frame, request.ctx, epoch, "", request.session, request.authorized, request.policyGeneration)
		return ownerReply{proposal: p, err: err}
	case requestProposeBatch:
		p, err := r.admitBatch(request.frame, request.ctx, epoch, request.session, request.authorized, request.policyGeneration)
		return ownerReply{batchProposal: p, err: err}
	case requestProposeSettlementBatch:
		return r.proposeSettlementBatchOwner(request)
	case requestClaim:
		return r.beginClaim(request)
	case requestPolicyInstall:
		if err := request.ctx.Err(); err != nil {
			return ownerReply{err: errors.Join(ErrMetadataUnavailable, err)}
		}
		state, err := r.state.Meta()
		if err != nil {
			return ownerReply{err: err}
		}
		raftStatus := r.node.Status()
		termAtCommit, _ := r.memory.Term(raftStatus.Commit)
		actual := r.policyStatus(state, raftStatus, termAtCommit)
		if err := request.ctx.Err(); err != nil {
			return ownerReply{err: errors.Join(ErrMetadataUnavailable, err)}
		}
		err = r.policyGate.Install(request.policyRequest, request.policyProof, actual)
		return ownerReply{err: err}
	case requestStep:
		if request.message.Type == raftpb.MsgSnap && r.serviceReadsBusy() {
			return ownerReply{err: ErrNotAdmitted}
		}
		err := r.runtime.run(epoch, func() error { return r.node.Step(*request.message) })
		return ownerReply{err: err}
	case requestPeerStep:
		err := r.stepPeerMessage(request.peer, *request.message, epoch)
		return ownerReply{err: err}
	case requestPeerSnapshotStep:
		if err := r.validatePeerHeader(request.peer, *request.message, epoch, true); err != nil {
			return ownerReply{err: err}
		}
		if r.serviceReadsBusy() {
			return ownerReply{err: ErrNotAdmitted}
		}
		current, err := r.state.Meta()
		if err == nil {
			err = r.runtime.run(epoch, func() error {
				return r.admitVerifiedSnapshot(current, request.peer, *request.message, request.receivedSnapshotMeta,
					func() error { return r.node.Step(*request.message) })
			})
		}
		return ownerReply{err: err}
	case requestReplicaFacts:
		facts, err := r.captureReplicaFacts()
		return ownerReply{facts: facts, err: err}
	case requestPeerUnreachable:
		state, err := r.state.Meta()
		if err != nil {
			return ownerReply{err: err}
		}
		if validateAppliedPeerMember(state.ConfState, r.identity.ReplicaID, request.peerReplicaID) != nil {
			return ownerReply{err: ErrPeerRejected}
		}
		err = r.runtime.run(epoch, func() error { r.node.ReportUnreachable(request.peerReplicaID); return nil })
		return ownerReply{err: err}
	case requestTick:
		err := r.runtime.run(epoch, func() error { r.node.Tick(); return nil })
		return ownerReply{err: err}
	case requestCampaign:
		err := r.runtime.run(epoch, func() error { return r.node.Campaign() })
		return ownerReply{err: err}
	case requestRead:
		err := r.state.Read(request.read)
		var fault *storage.Fault
		if errors.As(err, &fault) {
			r.fail(err)
		}
		return ownerReply{err: err}
	case requestDataRead:
		return r.beginDataRead(request)
	case requestReadBody:
		return r.beginInternalBodyRead(request)
	case requestReadBodyAuthorized:
		return r.beginServiceBodyRead(request)
	case requestSnapshotBuild:
		b, err := r.captureSnapshot(request.snapshot, epoch)
		return ownerReply{snapshot: b, err: err}
	case requestSnapshotPublish:
		return r.commitSnapshotPublication(request, epoch)
	case requestSnapshotCompact:
		return ownerReply{err: r.compactPublishedSnapshot(request.compactIndex, epoch)}
	case requestSnapshotReport:
		err := r.runtime.run(epoch, func() error {
			status := raft.SnapshotFailure
			if request.snapshotSuccess {
				status = raft.SnapshotFinish
			}
			r.node.ReportSnapshot(request.snapshotPeer, status)
			return nil
		})
		return ownerReply{err: err}
	case requestCollectBody:
		if err := r.runtime.run(epoch, func() error { return nil }); err != nil {
			return ownerReply{err: err}
		}
		if !r.beginSnapshotWorker() {
			return ownerReply{err: ErrStopped}
		}
		r.bodyStoreMu.RLock()
		return ownerReply{bodyStore: r.body, catalog: r.catalog}
	case requestRetireSnapshot:
		return r.captureSnapshotRetirement(epoch, request.generation)
	}
	return ownerReply{err: ErrNotAdmitted}
}

func (r *Runner) admit(data []byte, ctx context.Context, epoch uint64, timerKey string, session auth.Session, authorized bool, policyGeneration uint64) (Proposal, error) {
	frame, err := logcodec.Decode(data)
	if err != nil {
		return Proposal{}, errors.Join(ErrNotAdmitted, err)
	}
	if frame.Kind != logcodec.KindCommand || frame.Scope != r.identity.Scope || frame.Origin.ReplicaID != r.identity.ReplicaID || frame.Origin.RunID != r.directory.RunID() || frame.ExecutionSource != nil {
		return Proposal{}, ErrNotAdmitted
	}
	meta, err := r.state.Meta()
	if err != nil {
		return Proposal{}, err
	}
	status := r.node.Status()
	termAtCommit, _ := r.memory.Term(status.Commit)
	var authAdmission auth.Admission
	var admission CreationAdmission
	var factsState storage.ReplicaState
	var expectedExecution queue.ServiceExecution
	if (r.options.CreationGate != nil || authorized) && timerKey == "" {
		var stateErr error
		factsState, stateErr = r.state.ReplicaState()
		if stateErr != nil {
			return Proposal{}, stateErr
		}
		admission = CreationAdmission{Scope: r.identity.Scope, RunID: r.directory.RunID(), LifecycleEpoch: uint64(factsState.Queue.Fence.Epoch), RuntimeEpoch: epoch}
		if authorized {
			permissions, permissionErr := auth.PermissionsForQueueCommand(frame.Command.Kind)
			if permissionErr != nil || factsState.Queue.QueueUID != r.identity.Scope.QueueUID || factsState.Queue.PartitionUID != r.identity.Scope.PartitionUID || factsState.Queue.OwnerGroupUID != r.identity.Scope.OwnerGroupUID || frame.Command.QueueUID != factsState.Queue.QueueUID || frame.Command.PartitionUID != factsState.Queue.PartitionUID {
				return Proposal{}, auth.ErrPermissionDenied
			}
			authAdmission = auth.Admission{Scope: auth.ScopeData, QueueUID: factsState.Queue.QueueUID, PartitionUID: factsState.Queue.PartitionUID, OwnerGroupUID: factsState.Queue.OwnerGroupUID, LifecycleEpoch: uint64(factsState.Queue.Fence.Epoch), Operation: frame.Command.Kind, Permissions: permissions}
			target, targetErr := r.dataServiceTarget(uint64(factsState.Queue.Fence.Epoch), r.dataTarget.PlacementEpoch)
			if targetErr != nil {
				return Proposal{}, targetErr
			}
			expectedExecution, err = r.options.AuthGate.DataExecution(session, target)
			if err != nil {
				return Proposal{}, err
			}
			frame.ExecutionSource = &queue.DataExecutionSource{Service: &expectedExecution}
			data, err = logcodec.Encode(frame)
			if err != nil {
				return Proposal{}, errors.Join(ErrNotAdmitted, err)
			}
		} else {
			source, sourceErr := dataExecutionSource(frame)
			if sourceErr != nil || source.SystemOperation == "" {
				return Proposal{}, ErrNotAdmitted
			}
			frame.ExecutionSource = &source
			data, err = logcodec.Encode(frame)
			if err != nil {
				return Proposal{}, errors.Join(ErrNotAdmitted, err)
			}
		}
	}
	if !authorized && frame.ExecutionSource == nil {
		source, sourceErr := dataExecutionSource(frame)
		if sourceErr != nil || source.SystemOperation == "" {
			return Proposal{}, ErrNotAdmitted
		}
		frame.ExecutionSource = &source
		data, err = logcodec.Encode(frame)
		if err != nil {
			return Proposal{}, errors.Join(ErrNotAdmitted, err)
		}
	}
	claim := frame.Command.Kind == queue.CmdClaim
	class, classified := classifyCommand(frame.Command.Kind)
	if !classified {
		return Proposal{}, ErrNotAdmitted
	}
	frameBytes := uint64(len(data))
	done := make(chan Outcome, 1)
	err = r.runtime.run(epoch, func() error {
		if ctx.Err() != nil {
			return errors.Join(ErrNotAdmitted, ctx.Err())
		}
		if status.RaftState != raft.StateLeader {
			return ErrNotLeader
		}
		if !r.timerReady || meta.GenesisPosition.Index == 0 || termAtCommit != status.Term || meta.AppliedIndex != status.Commit {
			return ErrNotReady
		}
		if r.options.AdmissionLimits == nil {
			if len(r.pending) >= 256 {
				return ErrNotAdmitted
			}
		} else if reason := r.publicAdmissionReason(class, frameBytes, timerKey != ""); reason != AdmissionRejectNone {
			r.noteAdmissionReject(reason)
			return admissionError(reason)
		}
		if claim && r.timers.leaseCount()+r.reserved >= maxTimerEntries {
			return ErrNotAdmitted
		}
		appendProposal := func() error {
			if ctx.Err() != nil || r.runtime.epoch() != epoch || !r.runtime.enabled.Load() {
				return errors.Join(ErrNotAdmitted, ctx.Err(), ErrStopped)
			}
			publishBytes := uint64(0)
			if r.options.AdmissionLimits != nil && frame.Command.Kind == queue.CmdPublish {
				if !r.options.PublishBudget.TryAcquire(frameBytes) {
					r.noteAdmissionReject(AdmissionRejectNodePublishBytes)
					return ErrNotAdmitted
				}
				publishBytes = frameBytes
			}
			if err := r.node.Propose(data); err != nil {
				if publishBytes != 0 {
					r.options.PublishBudget.Release(publishBytes)
				}
				return errors.Join(ErrNotAdmitted, err)
			}
			r.startObservedOperation(frame.Origin, ctx, observationOperationForCommand(frame.Command.Kind))
			r.pending[frame.Origin] = pendingProposal{done: done, ctx: ctx, claim: claim, timerKey: timerKey, admissionClass: class, frameBytes: frameBytes, publishBytes: publishBytes, publicReservation: r.options.AdmissionLimits != nil}
			if claim {
				r.reserved++
				r.claimReservations[frame.Command.EntryID] = frame.Origin
			}
			if timerKey != "" {
				r.timerPending[timerKey] = frame.Origin
			}
			r.admissionRejectReason = AdmissionRejectNone
			if r.options.AdmissionLimits != nil {
				pending := r.pending[frame.Origin]
				pending.stopCancel = context.AfterFunc(ctx, r.signalBatchCancel)
				r.pending[frame.Origin] = pending
			}
			return nil
		}
		finalAppend := appendProposal
		if policyGeneration != 0 {
			current := r.policyStatus(meta, status, termAtCommit)
			old := finalAppend
			finalAppend = func() error { return r.policyGate.admit(policyGeneration, current, old) }
		}
		if r.options.CreationGate != nil && timerKey == "" {
			old := finalAppend
			finalAppend = func() error { return r.options.CreationGate.Admit(admission, old) }
		}
		if authorized {
			return r.options.AuthGate.AdmitDataExecution(session, authAdmission, expectedExecution, finalAppend)
		}
		return finalAppend()
	})
	if err != nil {
		return Proposal{}, err
	}
	return Proposal{Origin: frame.Origin, Done: done}, nil
}

func (r *Runner) dataServiceTarget(lifecycleEpoch, placementEpoch uint64) (queue.ServiceTarget, error) {
	target := r.dataTarget
	if target.Validate() != nil || target.ClusterUID != r.identity.Scope.ClusterUID || target.QueueUID != r.identity.Scope.QueueUID || target.PartitionUID != r.identity.Scope.PartitionUID || target.OwnerGroupUID != r.identity.Scope.OwnerGroupUID || lifecycleEpoch == 0 || target.LifecycleEpoch != lifecycleEpoch || placementEpoch == 0 || target.PlacementEpoch != placementEpoch {
		return queue.ServiceTarget{}, auth.ErrPermissionDenied
	}
	return target, nil
}

func (r *Runner) policyStatus(metaState storage.StateMeta, status raft.Status, termAtCommit uint64) Status {
	return Status{Enabled: r.runtime.enabled.Load(), Ready: r.timerReady && metaState.GenesisPosition.Index > 0 && metaState.AppliedIndex == status.Commit && termAtCommit == status.Term, Leader: status.RaftState == raft.StateLeader, RunID: r.directory.RunID(), Term: status.Term, LeaderSession: r.session}
}

func persistReady(log storage.RaftLogStore, memory *raft.MemoryStorage, ready raft.Ready) error {
	if !raft.IsEmptySnap(ready.Snapshot) {
		return &storage.Fault{Code: storage.FaultUnsupported}
	}
	if err := log.Persist(ready.HardState, ready.Entries); err != nil {
		return err
	}
	if err := memory.Append(ready.Entries); err != nil {
		return err
	}
	if !raft.IsEmptyHardState(ready.HardState) {
		return memory.SetHardState(ready.HardState)
	}
	return nil
}

func (r *Runner) observePersistedHardState(hardState raftpb.HardState) {
	if raft.IsEmptyHardState(hardState) || hardState.Term <= r.electionTermHighwater {
		return
	}
	if hardState.Vote == r.identity.ReplicaID && r.localElections < math.MaxUint64 {
		r.localElections++
	}
	r.electionTermHighwater = hardState.Term
}

func (r *Runner) drainReady() error {
	epoch := r.runtime.epoch()
	for {
		var hasReady bool
		if err := r.runtime.run(epoch, func() error { hasReady = r.node.HasReady(); return nil }); err != nil {
			return err
		}
		if !hasReady {
			break
		}
		var ready raft.Ready
		if err := r.runtime.run(epoch, func() error { ready = r.node.Ready(); return nil }); err != nil {
			return err
		}
		r.runtime.pending(uint64(len(ready.CommittedEntries)))
		installedSnapshot := !raft.IsEmptySnap(ready.Snapshot)
		if installedSnapshot {
			var err error
			epoch, err = r.installReadySnapshot(&ready, epoch)
			if err != nil {
				return err
			}
		}
		for _, entry := range ready.CommittedEntries {
			r.applyLagEntries++
			r.applyLagBytes += uint64(len(entry.Data))
		}
		syncSequence := uint64(0)
		syncSequenceSource, hasSyncSequence := r.log.(interface{ LastSyncSequence() uint64 })
		if hasSyncSequence {
			syncSequence = syncSequenceSource.LastSyncSequence()
		}
		persistErr := persistReady(r.log, r.memory, ready)
		if hasSyncSequence && syncSequenceSource.LastSyncSequence() != syncSequence {
			if measured, ok := r.log.(interface{ LastSyncDuration() time.Duration }); ok {
				r.lastSync = measured.LastSyncDuration()
				r.emitStorageStage(Event{Kind: "STORAGE_STAGE", Position: queue.Position{Index: ready.HardState.Commit}, Term: ready.HardState.Term, Stage: StageWALSync, Duration: r.lastSync})
			}
		}
		if persistErr != nil {
			if timed, ok := r.log.(interface{ LastSyncFailed() bool }); ok && timed.LastSyncFailed() {
				r.emitStorageFailure(Event{Kind: "STORAGE_FAILURE", Position: queue.Position{Index: ready.HardState.Commit}, Term: ready.HardState.Term, Failure: FailureWALSync})
			}
			return persistErr
		}
		r.observePersistedHardState(ready.HardState)
		if err := r.runtime.run(epoch, func() error { return nil }); err != nil {
			return err
		}
		r.persisted, _ = r.memory.LastIndex()
		// ReadState在WAL同步后登记；结果仍必须等本Ready的提交项全部apply。
		r.consumeDataReadStates(ready.ReadStates)
		if len(ready.ReadStates) != 0 && r.options.Hook != nil {
			if err := r.options.Hook(dataReadAfterReadStatePoint); err != nil {
				return err
			}
		}
		if !installedSnapshot {
			if err := r.dispatchReadyMessages(epoch, ready.Messages); err != nil {
				return err
			}
		}
		for _, entry := range ready.CommittedEntries {
			if err := r.runtime.run(epoch, func() error { return nil }); err != nil {
				return err
			}
			r.bodyAppendCount = 0
			r.bodyAppendDuration = 0
			start := time.Now()
			bodyAppendsBefore := r.bodyAppendCount
			_, transactionsBefore := r.state.TransactionObservation()
			var outcome storage.AppliedCommand
			var batchOutcome storage.AppliedBatchCommand
			var claimOutcome storage.AppliedBatchCommand
			var serviceFenceResult storage.AppliedServiceFence
			var serviceCapabilityResult storage.AppliedServiceCapability
			var appliedServiceCapability bool
			var appliedServiceFence bool
			var origin logcodec.Origin
			var appliedBatch bool
			var appliedClaim bool
			var eventCode string
			var commandKind queue.CommandKind
			var changedServiceNode string
			sourceStateChanged := entry.Type != raftpb.EntryNormal
			eventResult := ObserveFailed
			if entry.Type == raftpb.EntryNormal && len(entry.Data) > 0 {
				frame, err := logcodec.Decode(entry.Data)
				if err != nil {
					return err
				}
				if frame.Scope != r.identity.Scope {
					return &storage.Fault{Code: storage.FaultCorrupt}
				}
				switch frame.Kind {
				case logcodec.KindReplicaMembership:
					origin = frame.Origin
					_, err = r.state.ApplyReplicaMembership(entry, *frame.Membership)
					eventCode = "MEMBERSHIP_PREPARED"
					eventResult = ObserveApplied
				case logcodec.KindServiceCapability:
					origin = frame.Origin
					appliedServiceCapability = true
					serviceCapabilityResult, err = r.state.ApplyServiceCapability(entry, *frame.ServiceCapability)
					if serviceCapabilityResult.Code == queue.ServiceFenceApplied {
						changedServiceNode = frame.ServiceCapability.Fence.Token.NodeUID
					}
					eventCode = string(serviceCapabilityResult.Code)
					eventResult = serviceFenceObservation(serviceCapabilityResult.Code)
				case logcodec.KindServiceFence:
					origin = frame.Origin
					appliedServiceFence = true
					serviceFenceResult, err = r.state.ApplyServiceFence(entry, *frame.ServiceFence)
					if serviceFenceResult.Code == queue.ServiceFenceApplied {
						changedServiceNode = frame.ServiceFence.Token.NodeUID
					}
					eventCode = string(serviceFenceResult.Code)
					eventResult = serviceFenceObservation(serviceFenceResult.Code)
				case logcodec.KindCommand:
					origin = frame.Origin
					commandKind = frame.Command.Kind
					source, sourceErr := dataExecutionSource(frame)
					if sourceErr != nil {
						return sourceErr
					}
					outcome, err = r.state.ApplyCommand(entry, *frame.Command, r.body, source)
					eventCode = string(outcome.Result.Code)
					eventResult = observationResultForCode(outcome.Result.Code)
				case logcodec.KindBatch:
					origin = frame.Origin
					commandKind = frame.Batch.Kind
					appliedBatch = true
					source, sourceErr := dataExecutionSource(frame)
					if sourceErr != nil {
						return sourceErr
					}
					batchOutcome, err = r.state.ApplyBatchCommand(entry, *frame.Batch, r.body, source)
					eventCode = string(frame.Batch.Kind)
					eventResult = batchObservationResult(batchOutcome.Result)
				case logcodec.KindClaimBatch:
					origin = frame.Origin
					commandKind = queue.CmdClaim
					appliedBatch = true
					appliedClaim = true
					source, sourceErr := dataExecutionSource(frame)
					if sourceErr != nil {
						return sourceErr
					}
					claimOutcome, err = r.state.ApplyClaimBatchCommand(entry, *frame.Claim, r.body, source)
					eventCode = string(queue.CmdClaim)
					eventResult = batchObservationResult(claimOutcome.Result)
				case logcodec.KindGenesis:
					sourceStateChanged = true
					err = r.state.ApplyGenesis(entry, *frame.Genesis)
				default:
					err = &storage.Fault{Code: storage.FaultCorrupt, Cause: errors.New("已提交帧类型未知")}
				}
				if err != nil {
					if r.bodyAppendCount != bodyAppendsBefore {
						r.emitStorageStage(Event{Kind: "STORAGE_STAGE", Position: queue.Position{Index: entry.Index}, Term: entry.Term, Stage: StageBodyAppend, Duration: r.bodyAppendDuration})
					}
					if transaction, sequence := r.state.TransactionObservation(); sequence != transactionsBefore && transaction > 0 {
						r.emitStorageStage(Event{Kind: "STORAGE_STAGE", Position: queue.Position{Index: entry.Index}, Term: entry.Term, Stage: StageDBTransaction, Duration: transaction})
					}
					if errors.Is(err, storage.ErrBodyWrite) {
						r.emitStorageFailure(Event{Kind: "STORAGE_FAILURE", Position: queue.Position{Index: entry.Index}, Term: entry.Term, Failure: FailureBodyWrite})
					} else if errors.Is(err, storage.ErrDBTransaction) {
						r.emitStorageFailure(Event{Kind: "STORAGE_FAILURE", Position: queue.Position{Index: entry.Index}, Term: entry.Term, Failure: FailureDBTransaction})
					}
					return err
				}
			} else {
				if err := applyRecoveredEntry(&recoveryResources{directory: r.directory, log: r.log, state: r.state, body: r.body, node: r.node, memory: r.memory}, r.identity, entry); err != nil {
					return err
				}
			}
			r.lastApply = time.Since(start)
			if r.bodyAppendCount != bodyAppendsBefore {
				r.emitStorageStage(Event{Kind: "STORAGE_STAGE", Position: queue.Position{Index: entry.Index}, Term: entry.Term, Stage: StageBodyAppend, Duration: r.bodyAppendDuration})
			}
			if transaction, sequence := r.state.TransactionObservation(); sequence != transactionsBefore && transaction > 0 {
				r.emitStorageStage(Event{Kind: "STORAGE_STAGE", Position: queue.Position{Index: entry.Index}, Term: entry.Term, Stage: StageDBTransaction, Duration: transaction})
			}
			if err := r.runtime.run(epoch, func() error {
				if appliedClaim {
					for _, result := range claimOutcome.Result.Items {
						r.invalidateServiceClaimLease(result)
					}
				} else if appliedBatch {
					for _, result := range batchOutcome.Result.Items {
						r.invalidateServiceClaimLease(result)
					}
				} else {
					r.invalidateServiceClaimLease(outcome.Result)
				}
				if changedServiceNode != "" {
					if r.serviceReadNodeChanges == nil {
						r.serviceReadNodeChanges = make(map[string]uint64)
					}
					// 只有实际写入持久围栏或授权时才记录。键数受本分区围栏行数限制。
					r.serviceReadNodeChanges[changedServiceNode] = entry.Index
				}
				if sourceStateChanged || commandKind == queue.CmdQueueFence {
					r.advanceServiceReadFenceVersion()
				}
				r.runtime.applied(entry.Index)
				return nil
			}); err != nil {
				return err
			}
			if r.applyLagEntries > 0 {
				r.applyLagEntries--
			}
			entryBytes := uint64(len(entry.Data))
			if entryBytes >= r.applyLagBytes {
				r.applyLagBytes = 0
			} else {
				r.applyLagBytes -= entryBytes
			}
			if !appliedServiceFence && !appliedServiceCapability && r.timerReady && r.node.Status().RaftState == raft.StateLeader {
				effects := outcome.Effects
				if appliedBatch {
					effects = batchOutcome.Effects
				}
				if appliedClaim {
					effects = claimOutcome.Effects
				}
				if len(effects.NotifyReady) != 0 {
					r.signalClaimWake()
				}
				if err := r.runtime.run(epoch, func() error { return r.timers.apply(effects) }); err != nil {
					if !errors.Is(err, errTimerCapacity) {
						return err
					}
					if err := r.runtime.run(epoch, func() error { r.timerReady, r.resourceBlocked, r.resourceIndex = false, true, entry.Index; return nil }); err != nil {
						return err
					}
				}
			}
			if err := r.hook(storage.BeforeCompletion); err != nil {
				return err
			}
			if err := r.runtime.run(epoch, func() error {
				if appliedServiceCapability {
					r.completeServiceCapability(origin, serviceCapabilityResult)
				} else if appliedServiceFence {
					r.completeServiceFence(origin, serviceFenceResult)
				} else if appliedBatch {
					if !appliedClaim {
						r.completeBatch(origin, batchOutcome.Result)
						r.endObservedOperation(origin, batchObservationResult(batchOutcome.Result), queue.Position{Index: entry.Index}, entry.Term)
					}
				} else {
					r.complete(origin, outcome.Result)
					r.endObservedOperation(origin, observationResultForCode(outcome.Result.Code), queue.Position{Index: entry.Index}, entry.Term)
				}
				event := Event{Kind: "APPLY", QueueUID: r.identity.Scope.QueueUID, PartitionUID: r.identity.Scope.PartitionUID, Position: queue.Position{Index: entry.Index}, Term: entry.Term, Code: eventCode, Result: eventResult, Duration: r.lastApply}
				if r.options.EventSink != nil && !enqueueEvent(r.events, event) {
					r.dropped.Add(1)
				}
				return nil
			}); err != nil {
				return err
			}
			if appliedClaim {
				r.completeClaim(origin, claimOutcome.Result)
				r.endObservedOperation(origin, batchObservationResult(claimOutcome.Result), queue.Position{Index: entry.Index}, entry.Term)
				for _, item := range claimOutcome.Result.Items {
					if item.Code == queue.CodeApplied && item.DeliveryCount > 0 {
						r.emitDeliveryCountEvent(entry, item.DeliveryCount)
					}
				}
			} else if commandKind == queue.CmdClaim && outcome.Result.Code == queue.CodeApplied && outcome.Result.DeliveryCount > 0 {
				r.emitDeliveryCountEvent(entry, outcome.Result.DeliveryCount)
			}
			if commandKind == queue.CmdACKBatch {
				for i, disposition := range batchOutcome.LateACK {
					if disposition == storage.LateACKNone || i >= len(batchOutcome.Result.Items) {
						continue
					}
					item := batchOutcome.Result.Items[i]
					r.emitEvent(Event{Kind: "ACK", QueueUID: r.identity.Scope.QueueUID, PartitionUID: r.identity.Scope.PartitionUID, Position: queue.Position{Index: entry.Index, Ordinal: uint32(i)}, Term: entry.Term, Code: string(item.Code), Result: observationResultForCode(item.Code), LateACK: partitionLateACKDisposition(disposition)})
				}
			}
			if commandKind == queue.CmdExpire && outcome.Result.Code == queue.CodeApplied {
				r.emitEvent(Event{Kind: "EXPIRE", QueueUID: r.identity.Scope.QueueUID, PartitionUID: r.identity.Scope.PartitionUID, Position: queue.Position{Index: entry.Index}, Term: entry.Term, Code: string(outcome.Result.Code), Result: ObserveApplied, DeliveryCount: outcome.Result.DeliveryCount})
			}
			if commandKind == queue.CmdACK {
				result := observationResultForCode(outcome.Result.Code)
				r.emitEvent(Event{Kind: "ACK", QueueUID: r.identity.Scope.QueueUID, PartitionUID: r.identity.Scope.PartitionUID, Position: queue.Position{Index: entry.Index}, Term: entry.Term, Code: string(outcome.Result.Code), Result: result, LateACK: partitionLateACKDisposition(outcome.LateACK)})
			}
		}
		if r.snapshotRebuildPending {
			if err := r.catalog.CompleteRebuild(); err != nil {
				_ = r.catalog.BlockGC()
				r.fail(&storage.Fault{Code: storage.FaultApply, Cause: err})
				return err
			}
			r.snapshotRebuildPending = false
		}
		if installedSnapshot {
			if err := r.dispatchReadyMessages(epoch, ready.Messages); err != nil {
				return err
			}
		}
		r.runtime.pending(0)
		if err := r.hook(storage.BeforeAdvance); err != nil {
			return err
		}
		if err := r.runtime.run(epoch, func() error { r.node.Advance(ready); return nil }); err != nil {
			return err
		}
		r.completeDataReads()
	}
	return r.refreshLeader()
}

func (r *Runner) dispatchReadyMessages(epoch uint64, messages []raftpb.Message) error {
	for _, message := range messages {
		if message.Type == raftpb.MsgSnap {
			// 正文走仓库复制，Raft消息只保留metadata与规范lookup key。
			r.startSnapshotTransfer(epoch, message)
			continue
		}
		copy, err := cloneMessage(message)
		if err != nil {
			return err
		}
		if err = r.runtime.run(epoch, func() error {
			if r.options.Transport != nil {
				if !r.options.Transport.TrySend(r.directory.Identity(), r.directory.RunID(), epoch, copy) {
					r.node.ReportUnreachable(copy.To)
				}
			}
			return nil
		}); err != nil {
			return err
		}
	}
	return nil
}
func (r *Runner) complete(origin logcodec.Origin, result queue.Result) {
	p, ok := r.pending[origin]
	if !ok || p.batchDone != nil {
		return
	}
	r.releasePending(origin, p)
	outcome := Outcome{Result: result}
	if p.ctx.Err() != nil {
		outcome = Outcome{Err: ErrUnknown}
	}
	select {
	case p.done <- outcome:
	default:
	}
}
func (r *Runner) refreshLeader() error {
	status := r.node.Status()
	if status.RaftState != raft.StateLeader {
		if r.leaderTerm != 0 {
			r.invalidateDataReads(ErrNotLeader, true)
			r.abandonPending()
			r.leaderTerm = 0
			r.timerReady = false
			r.genesisPending = false
		}
		return nil
	}
	if status.Term != r.leaderTerm {
		r.invalidateDataReads(ErrNotLeader, true)
		r.abandonPending()
		r.leaderTerm = status.Term
		r.session++
		r.timerReady = false
		r.genesisPending = false
	}
	meta, _, err := r.state.CommittedView()
	if err != nil {
		return err
	}
	term, _ := r.memory.Term(status.Commit)
	if term != status.Term || meta.AppliedIndex != status.Commit {
		return nil
	}
	if meta.GenesisPosition.Index == 0 {
		if !r.genesisPending {
			frame, err := logcodec.Encode(logcodec.Frame{Kind: logcodec.KindGenesis, Scope: r.identity.Scope, Genesis: &logcodec.Genesis{Scope: r.identity.Scope, InitialPeers: r.identity.InitialPeers}})
			if err != nil {
				return err
			}
			if err = r.runtime.run(r.runtime.epoch(), func() error {
				if err := r.node.Propose(frame); err != nil {
					return err
				}
				r.genesisPending = true
				return nil
			}); err != nil {
				return err
			}
			return r.drainReady()
		}
		return nil
	}
	if !r.timerReady {
		if r.resourceBlocked && r.resourceIndex == meta.AppliedIndex {
			return nil
		}
		epoch := r.runtime.epoch()
		candidate := newTimerEngine(r.options.Clock, r.identity.Scope)
		if err = candidate.rebuild(status.Term, r.session, r.state); err != nil {
			if errors.Is(err, errTimerCapacity) {
				return r.runtime.run(epoch, func() error { r.resourceBlocked, r.resourceIndex = true, meta.AppliedIndex; return nil })
			}
			return err
		}
		return r.runtime.run(epoch, func() error { r.timers = candidate; r.timerReady, r.resourceBlocked = true, false; return nil })
	}
	return nil
}

// installReadySnapshot在Raft Ready可见后，按marker、WAL、内存与派生stores顺序安装。
func (r *Runner) installReadySnapshot(ready *raft.Ready, epoch uint64) (resultEpoch uint64, retErr error) {
	if ready == nil || raft.IsEmptySnap(ready.Snapshot) || ready.Snapshot.Metadata.Index == 0 || ready.Snapshot.Metadata.Term == 0 {
		return epoch, storage.ErrSnapshotFormat
	}
	if err := r.runtime.run(epoch, func() error { return nil }); err != nil {
		return epoch, err
	}
	metadata := ready.Snapshot.Metadata
	position := queue.Position{Index: metadata.Index}
	span := startSnapshotOperation(r.options.OperationObserver, context.Background(), r.identity.Scope, SnapshotPhaseInstall)
	defer func() {
		result := ObserveApplied
		if retErr != nil {
			result = ObserveFailed
			if !errors.Is(retErr, ErrStopped) {
				r.emitStorageFailure(Event{Kind: "STORAGE_FAILURE", Position: position, Term: metadata.Term, Failure: FailureSnapshotInstall})
			}
		}
		span.end(result, position, metadata.Term)
	}()
	if err := r.runtime.snapshotBegin(epoch); err != nil {
		return epoch, err
	}
	defer r.runtime.snapshotDone(epoch)
	validateCtx := storage.WithSnapshotProgress(context.Background(), func(string) error { return r.runtime.snapshotProgress(epoch) })
	repo, err := storage.OpenSnapshotRepository(r.directory, storage.DefaultSnapshotRepositoryLimits())
	if err != nil {
		return epoch, err
	}
	manifest, err := repo.Lookup(validateCtx, metadata.Index, metadata.Term, metadata.ConfState)
	if err != nil || manifest == nil {
		return epoch, errors.Join(storage.ErrSnapshotMissing, err)
	}
	key, err := storage.SnapshotLookupKey(manifest.Scope, manifest.Index, manifest.Term, manifest.ConfState)
	if err != nil || string(ready.Snapshot.Data) != key {
		return epoch, errors.Join(storage.ErrSnapshotConflict, err, errors.New("Raft快照Data不是规范lookup key"))
	}
	generation, err := repo.ReadGeneration(validateCtx, *manifest)
	if err != nil {
		return epoch, err
	}
	current, err := r.state.Meta()
	if err != nil {
		return epoch, err
	}
	if err := storage.ValidateReplicaMembershipSnapshotFloor(current, generation.Rows.Info.Meta); err != nil {
		return epoch, err
	}
	operation, err := r.directory.AcquireOperation()
	if err != nil {
		return epoch, err
	}
	operationFinished := false
	defer func() {
		if !operationFinished {
			closeErr := operation.Close()
			if closeErr != nil {
				retErr = errors.Join(retErr, closeErr)
				if snapshotOperationUnknown(closeErr) {
					retErr = errors.Join(retErr, operation.Freeze(closeErr), r.catalog.BlockGC())
					r.fail(&storage.Fault{Code: storage.FaultIO, Cause: retErr})
				}
			}
		}
	}()
	oldEpoch := epoch
	nextEpoch, err := r.advanceSnapshotEpoch(oldEpoch)
	if err != nil {
		return epoch, err
	}
	epoch = nextEpoch
	if err = r.runtime.snapshotBegin(epoch); err != nil {
		_ = operation.Freeze(err)
		operationFinished = true
		return epoch, err
	}
	defer r.runtime.snapshotDone(epoch)
	if buildErr := r.cancelSnapshotBuilds(oldEpoch); buildErr != nil {
		_ = r.catalog.BlockGC()
		_ = operation.Freeze(buildErr)
		operationFinished = true
		r.fail(&storage.Fault{Code: storage.FaultApply, Cause: buildErr})
		return epoch, buildErr
	}
	var installID [16]byte
	if _, err = rand.Read(installID[:]); err != nil {
		return epoch, err
	}
	installDir := filepath.Join(r.directory.RunDir(), "install-"+fmt.Sprintf("%x", installID[:]))
	if err = os.Mkdir(installDir, 0700); err != nil {
		return epoch, err
	}
	statePath := filepath.Join(installDir, "state.db")
	bodyDir := filepath.Join(installDir, "body")
	progressCtx := storage.WithSnapshotProgress(context.Background(), func(string) error { return r.runtime.snapshotProgress(epoch) })
	stores, err := repo.Restore(progressCtx, statePath, bodyDir, generation.Manifest, r.options.Hook)
	if err != nil {
		closeErr := closeRecoveryResources(&recoveryResources{state: stores.State, body: stores.Body})
		err = errors.Join(err, closeErr)
		if snapshotOperationUnknown(err) {
			err = errors.Join(err, operation.Freeze(err))
			operationFinished = true
			_ = r.catalog.BlockGC()
			r.fail(&storage.Fault{Code: storage.FaultIO, Cause: err})
		}
		return epoch, err
	}
	newRoots := make(map[[16]byte]storage.BodyProtection)
	newManifests := make(map[[16]byte]storage.SnapshotManifest)
	closeNew := func(cause error) error {
		closeErr := closeRecoveryResources(&recoveryResources{state: stores.State, body: stores.Body})
		result := errors.Join(cause, closeErr)
		if closeErr != nil || snapshotOperationUnknown(cause) {
			if stores.Catalog != nil {
				result = errors.Join(result, stores.Catalog.BlockGC())
			}
			result = errors.Join(result, r.catalog.BlockGC(), operation.Freeze(result))
			operationFinished = true
			r.fail(&storage.Fault{Code: storage.FaultIO, Cause: result})
		}
		return result
	}
	newRes := &recoveryResources{directory: r.directory, catalog: stores.Catalog, snapshotRoots: newRoots, snapshotRootManifests: newManifests}
	err = rebuildSnapshotRoots(newRes, repo)
	if err != nil {
		_ = stores.Catalog.BlockGC()
		return epoch, closeNew(err)
	}
	if _, ok := newRoots[generation.Manifest.Generation]; !ok {
		root, protectErr := stores.Catalog.Protect(storage.BodyRootGeneration, snapshotRootIDs(generation.Manifest))
		if protectErr != nil {
			_ = stores.Catalog.BlockGC()
			return epoch, closeNew(protectErr)
		}
		newRoots[generation.Manifest.Generation] = root
		newManifests[generation.Manifest.Generation] = generation.Manifest
	}
	currentFences, err := r.state.ServiceFences()
	if err != nil {
		return epoch, closeNew(err)
	}
	candidateFences, err := stores.State.ServiceFences()
	if err != nil {
		return epoch, closeNew(err)
	}
	if err := storage.ValidateServiceFenceFloor(currentFences, candidateFences); err != nil {
		return epoch, closeNew(errors.Join(storage.ErrSnapshotConflict, err))
	}
	currentCapabilities, err := r.state.ServiceCapabilities()
	if err != nil {
		return epoch, closeNew(err)
	}
	candidateCapabilities, err := stores.State.ServiceCapabilities()
	if err != nil {
		return epoch, closeNew(err)
	}
	if err := storage.ValidateServiceCapabilityFloor(currentCapabilities, candidateCapabilities, candidateFences); err != nil {
		return epoch, closeNew(errors.Join(storage.ErrSnapshotConflict, err))
	}
	log, ok := r.log.(storage.SnapshotLogStore)
	if !ok {
		return epoch, closeNew(&storage.Fault{Code: storage.FaultUnsupported})
	}
	if err = stores.State.RebuildCommittedView(); err != nil {
		return epoch, closeNew(err)
	}
	candidateMeta, _, viewErr := stores.State.CommittedView()
	if viewErr != nil || candidateMeta.AppliedIndex != metadata.Index || candidateMeta.AppliedTerm != metadata.Term || !reflect.DeepEqual(candidateMeta.ConfState, metadata.ConfState) {
		return epoch, closeNew(errors.Join(storage.ErrSnapshotConflict, viewErr))
	}
	marker := walpb.Snapshot{Index: metadata.Index, Term: metadata.Term, ConfState: &metadata.ConfState}
	if err = log.SaveSnapshot(marker); err != nil {
		if snapshotOperationUnknown(err) {
			_ = stores.Catalog.BlockGC()
			_ = r.catalog.BlockGC()
			_ = operation.Freeze(err)
			r.fail(&storage.Fault{Code: storage.FaultIO, Cause: err})
		}
		return epoch, closeNew(err)
	}
	if err = r.log.Persist(ready.HardState, ready.Entries); err != nil {
		_ = stores.Catalog.BlockGC()
		_ = r.catalog.BlockGC()
		_ = operation.Freeze(err)
		operationFinished = true
		r.fail(err)
		return epoch, closeNew(err)
	}
	r.snapshotAnchor = marker
	if err = r.memory.ApplySnapshot(ready.Snapshot); err == nil && len(ready.Entries) > 0 {
		err = r.memory.Append(ready.Entries)
	}
	if err == nil && !raft.IsEmptyHardState(ready.HardState) {
		err = r.memory.SetHardState(ready.HardState)
	}
	if err != nil {
		_ = stores.Catalog.BlockGC()
		_ = r.catalog.BlockGC()
		_ = operation.Freeze(err)
		operationFinished = true
		r.fail(&storage.Fault{Code: storage.FaultApply, Cause: err})
		return epoch, closeNew(err)
	}
	r.observePersistedHardState(ready.HardState)
	old := &recoveryResources{state: r.state, body: r.body}
	r.bodyStoreMu.Lock()
	r.state, r.body, r.catalog = stores.State, stores.Body, stores.Catalog
	r.advanceServiceReadFenceVersion()
	clear(r.serviceReadNodeChanges)
	r.snapshotRootsMu.Lock()
	r.snapshotRoots, r.snapshotRootManifests = newRoots, newManifests
	r.snapshotRootsMu.Unlock()
	if err = closeRecoveryResources(old); err != nil {
		r.bodyStoreMu.Unlock()
		_ = r.catalog.BlockGC()
		_ = operation.Freeze(err)
		operationFinished = true
		r.fail(&storage.Fault{Code: storage.FaultIO, Cause: err})
		return epoch, err
	}
	r.bodyStoreMu.Unlock()
	r.resetClaimsForSnapshot()
	r.resetPublicPending()
	r.applyLagEntries = 0
	r.applyLagBytes = 0
	r.persisted, _ = r.memory.LastIndex()
	r.snapshotAnchor = marker
	r.snapshotRebuildPending = true
	r.runtime.applied(metadata.Index)
	ready.Snapshot = raftpb.Snapshot{}
	ready.Entries = nil
	ready.HardState = raftpb.HardState{}
	operationFinished = true
	if err = operation.Close(); err != nil {
		_ = operation.Freeze(err)
		_ = r.catalog.BlockGC()
		r.fail(&storage.Fault{Code: storage.FaultIO, Cause: err})
		return epoch, err
	}
	return epoch, nil
}
func (r *Runner) abandonPending() {
	// 保留旧 single 的 disabled epoch 门禁；批次有独立 owner-only 清理路径。
	r.abandonServiceFencePending()
	r.abandonBatchPending()
	r.resetClaimsForLeadershipLoss()
	_ = r.runtime.run(r.runtime.epoch(), func() error {
		for origin, p := range r.pending {
			if p.publicReservation {
				r.notifyPendingUnknown(origin)
				if current, ok := r.pending[origin]; ok {
					r.releasePending(origin, current)
				}
				continue
			}
			if p.batchDone != nil || p.claimCount != 0 {
				continue
			}
			select {
			case p.done <- Outcome{Err: ErrUnknown}:
			default:
			}
			delete(r.pending, origin)
		}
		r.reserved = 0
		r.timerPending = make(map[string]logcodec.Origin)
		return nil
	})
}
func (r *Runner) proposeTimers() error {
	if !r.timerReady || r.node.Status().RaftState != raft.StateLeader {
		return nil
	}
	commands, err := r.timers.due(r.leaderTerm, r.session)
	if err != nil {
		return err
	}
	for _, command := range commands {
		key := timerCommandKey(command)
		if _, ok := r.timerPending[key]; ok {
			continue
		}
		seq := r.sequence.Add(1)
		if seq == 0 {
			return ErrStopped
		}
		data, err := logcodec.Encode(logcodec.Frame{Kind: logcodec.KindCommand, Scope: r.identity.Scope, Origin: logcodec.Origin{ReplicaID: r.identity.ReplicaID, RunID: r.directory.RunID(), Sequence: seq}, Command: &command})
		if err != nil {
			return err
		}
		if _, err = r.admit(data, context.Background(), r.runtime.epoch(), key, auth.Session{}, false, 0); err != nil && !errors.Is(err, ErrNotAdmitted) && !errors.Is(err, ErrNotReady) && !errors.Is(err, ErrNotLeader) {
			return err
		}
	}
	return nil
}
func timerCommandKey(command queue.Command) string {
	copy := command
	if copy.Expire != nil {
		v := *copy.Expire
		v.RetryDelay = 0
		copy.Expire = &v
	}
	data, _ := json.Marshal(copy)
	return fmt.Sprintf("%x", sha256.Sum256(data))
}
func (r *Runner) hook(point storage.Point) error {
	if r.options.Hook != nil {
		return r.options.Hook(point)
	}
	return nil
}
func (r *Runner) fail(err error) {
	code := storage.FaultIO
	var fault *storage.Fault
	if errors.As(err, &fault) {
		code = fault.Code
	}
	r.runtime.disable(code)
	r.signalBatchCancel()
	r.notifyDataReadOwner()
	r.signalClaimWake()
}
func (r *Runner) publish() {
	meta, counts, err := r.state.CommittedView()
	if err != nil {
		r.fail(err)
		return
	}
	rs := r.node.Status()
	usage := r.currentAdmissionUsage()
	waiters, activeClaimBytes := r.options.ClaimBudget.Snapshot()
	r.snapshotWorkerMu.Lock()
	snapshotWorkers := uint64(r.snapshotWorkerCount)
	r.snapshotWorkerMu.Unlock()
	r.snapshots.mu.Lock()
	snapshotWorkers += uint64(len(r.snapshots.builds))
	r.snapshots.mu.Unlock()
	s := &Status{Enabled: r.runtime.enabled.Load(), RunID: r.directory.RunID(), Epoch: r.runtime.epoch(), LeaderSession: r.session, Term: rs.Term, Commit: rs.Commit, Applied: meta.AppliedIndex, PersistedIndex: r.persisted, Leader: rs.RaftState == raft.StateLeader, ConfState: cloneConfState(meta.ConfState), Membership: meta.Membership.Clone(), PendingProposals: uint64(len(r.pending)), PendingBytes: usage.bytes, P1PendingEntries: usage.p1Entries, P1PendingBytes: usage.p1Bytes, P2PendingEntries: usage.p2Entries, P2PendingBytes: usage.p2Bytes, Waiters: waiters, ClaimActiveBytes: activeClaimBytes, ApplyLagEntries: r.applyLagEntries, ApplyLagBytes: r.applyLagBytes, SnapshotIndex: r.snapshotAnchor.Index, SnapshotWorkers: snapshotWorkers, AdmissionRejectReason: r.admissionRejectReason, ActiveTimers: r.timers.count(), DroppedEvents: r.dropped.Load(), LastWALSync: r.lastSync, LastDBApply: r.lastApply, LocalElections: r.localElections, QuorumReadIndex: r.quorumReadIndex, QuorumTerm: r.quorumTerm, QuorumLeaderSession: r.quorumLeaderSession, QuorumEpoch: r.quorumEpoch, QuorumRequestStarted: r.quorumRequestStarted}
	s.LastBodyAppend = r.lastBody
	s.ResourceBlocked = r.resourceBlocked
	s.DataTarget = r.dataTarget
	s.FollowingLeader = rs.RaftState == raft.StateFollower && rs.Lead != 0
	term, _ := r.memory.Term(rs.Commit)
	s.Ready = s.Enabled && s.Leader && r.timerReady && meta.GenesisPosition.Index > 0 && meta.AppliedIndex == rs.Commit && meta.AppliedIndex == r.runtime.progress.Load().index && term == rs.Term
	s.Available, s.Leased, s.RetryPending, s.DLQ = counts.Available, counts.Leased, counts.RetryPending, counts.DLQ
	s.SnapshotMaintenanceStopped = r.snapshotRetireStopped() != nil
	s.Completed, s.Discarded = counts.Completed, counts.Discarded
	s.Terminal = counts.Completed + counts.Discarded
	r.published.Store(s)
}
func (r *Runner) eventLoop() {
	defer close(r.eventsDone)
	if r.options.EventSink == nil {
		return
	}
	for {
		select {
		case <-r.eventsStop:
			return
		case event := <-r.events:
			r.options.EventSink.Emit(event)
		}
	}
}

func (r *Runner) emitEvent(event Event) {
	if r == nil || r.options.EventSink == nil {
		return
	}
	if !enqueueEvent(r.events, event) {
		r.dropped.Add(1)
	}
}

func (r *Runner) emitStorageStage(event Event) {
	event.QueueUID = r.identity.Scope.QueueUID
	event.PartitionUID = r.identity.Scope.PartitionUID
	r.emitEvent(event)
}

func (r *Runner) emitStorageFailure(event Event) {
	event.QueueUID = r.identity.Scope.QueueUID
	event.PartitionUID = r.identity.Scope.PartitionUID
	r.emitEvent(event)
}

func (r *Runner) emitDeliveryCountEvent(entry raftpb.Entry, count uint32) {
	r.emitEvent(Event{Kind: "CLAIM", QueueUID: r.identity.Scope.QueueUID, PartitionUID: r.identity.Scope.PartitionUID, Position: queue.Position{Index: entry.Index}, Term: entry.Term, Result: ObserveApplied, DeliveryCount: count})
}

func partitionLateACKDisposition(disposition storage.LateACKDisposition) LateACKDisposition {
	switch disposition {
	case storage.LateACKAccepted:
		return LateACKAccepted
	case storage.LateACKRejected:
		return LateACKRejected
	default:
		return ""
	}
}

func (r *Runner) watchdog() {
	defer close(r.watchdogDone)
	ticker := time.NewTicker(r.options.TickInterval)
	defer ticker.Stop()
	for {
		select {
		case <-r.stop:
			return
		case <-ticker.C:
			r.runtime.check()
			r.checkDataReadIOWatchdog()
			if !r.runtime.enabled.Load() {
				r.signalBatchCancel()
				r.notifyDataReadOwner()
			}
		}
	}
}
func cloneMessage(message raftpb.Message) (raftpb.Message, error) {
	data, err := message.Marshal()
	if err != nil {
		return raftpb.Message{}, err
	}
	var copied raftpb.Message
	err = copied.Unmarshal(data)
	return copied, err
}
