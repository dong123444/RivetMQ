package node

import (
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/dong123444/RivetMQ/internal/auth"
	"github.com/dong123444/RivetMQ/internal/logcodec"
	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/metaraft"
	"github.com/dong123444/RivetMQ/internal/metastore"
	"github.com/dong123444/RivetMQ/internal/partition"
	"github.com/dong123444/RivetMQ/internal/publicapi"
	"github.com/dong123444/RivetMQ/internal/queue"
	"github.com/dong123444/RivetMQ/internal/raftplane"
	"github.com/dong123444/RivetMQ/internal/storage"
	"go.etcd.io/bbolt"
	"go.etcd.io/raft/v3/raftpb"
)

// 两个变量只供node包内测试替换，生产路径始终使用真实存储实现。
var openPartition = partition.Open
var snapshotProgress func(logcodec.Scope, string) error

type Runtime struct {
	// 每个分区的落盘退役和打开互斥，避免关闭后仍被旧分配再次打开。
	replicaLifecycle            [32]sync.Mutex
	routeRefreshMu              sync.Mutex
	replacementPausedForTest    atomic.Bool // 分步故障用例在提交意图前冻结独立调度。
	replacementWorking          atomic.Bool
	replacementCursor           queue.PartitionUID // 仅由持有 replacementWorking 的任务访问。
	serviceDataPausedForTest    atomic.Bool        // 仅包内协议阶段测试冻结调度，生产默认不暂停。
	ownDataGrantSlot            chan struct{}
	pendingOwnDataGrant         *pendingOwnDataGrant // 由ownDataGrantSlot唯一拥有
	options                     Options
	bootID                      [16]byte
	meta                        atomic.Pointer[metaraft.Runner]
	server                      *raftplane.Server
	client                      *raftplane.Client
	transport                   *raftplane.Transport
	budget                      *raftplane.ConnectionBudget
	claimBudget                 *partition.ClaimBudget
	dataReadSlots               chan struct{}
	publicTopologyReads         publicTopologyReads
	metaCapabilitySlots         chan struct{}
	dataServiceSlots            chan struct{}
	dataReadBytes               atomic.Uint64
	sessionSigner               *auth.SessionSigner
	authGate                    atomic.Pointer[auth.Gate]
	dataGate                    atomic.Pointer[auth.Gate]
	dataAuthorityInstalled      atomic.Bool
	dataAuthoritySlot           chan struct{}
	pendingDataAuthorityInstall *meta.Command // 由dataAuthoritySlot唯一拥有
	managementAuthority         *auth.ManagementAuthority
	serviceClaim                atomic.Pointer[meta.ServiceClaim]
	serviceBootstrapMu          sync.Mutex
	serviceStartMu              sync.Mutex
	registrationNonce           [16]byte
	pendingRegistration         *meta.RegisterServiceInput
	registered                  atomic.Bool
	authInstalled               atomic.Bool
	dataRenewEnabled            atomic.Bool
	externalSealed              atomic.Bool
	refreshSlots                chan struct{}
	managementProofSlot         chan struct{} // 覆盖读取、安装到原回执确认，后台与同步刷新共用。
	serviceDone                 chan struct{}
	externalCtx                 context.Context
	externalCancel              context.CancelFunc
	externalMu                  sync.Mutex
	externalSeq                 uint64
	externalActive              map[uint64]struct{}
	externalWG                  sync.WaitGroup
	externalJoinOnce            sync.Once
	externalJoined              chan struct{}
	resourceMu                  sync.Mutex
	desiredResources            map[queue.QueueUID]struct{}
	resourceRefs                map[queue.QueueUID]uint32
	authorityProjection         map[queue.QueueUID]authorityResourceProjection
	authorityReadIndex          uint64
	dataAuthorityProjection     map[queue.QueueUID]authorityResourceProjection
	dataAuthorityReadIndex      uint64
	installAcks                 map[string]meta.ServiceInstallReceipt
	pendingInstallCommands      map[string]meta.Command
	pendingPolicyCommands       map[string]meta.Command
	routes                      *routeRegistry
	ctx                         context.Context
	cancel                      context.CancelFunc
	done                        chan struct{}
	coordDone                   chan struct{}
	unreachableDone             chan struct{}
	openSlots                   chan struct{}
	groupsMu                    sync.RWMutex
	groups                      map[logcodec.Scope]*managedGroup
	// 仅由coordinator循环拥有；跨tick继续全局发现，完整一轮后回到开头。
	creationScanCursor *metastore.AssignmentCursor
	queueLocks         [64]sync.Mutex
	closing            atomic.Bool
	closeMu            sync.Mutex
	unreachable        chan unreachableReport
	operationMu        sync.Mutex
	operationsClosed   bool
	operations         sync.WaitGroup
	operationErr       error
	orphanRunners      []*partition.Runner
	public             atomic.Pointer[publicapi.Server]
	publicClosed       bool
	observer           *publicObserver
	observerClosed     bool
	admissionLimits    *partition.AdmissionLimits
	publishBudget      *partition.PublishBudget
	snapshotBudget     *partition.SnapshotBudget
	// 快照周期维护状态：snapshotMaintainMu保护各分区空闲计数，snapshotLastTick记录上一轮apply位点。
	snapshotMaintainMu   sync.Mutex
	snapshotLastTick     map[logcodec.Scope]snapshotTickState
	snapshotLastMaintErr map[string]string
	serverClosed         bool
	metaClosed           bool
	transportClosed      bool
	clientClosed         bool
	budgetClosed         bool
	dataState            *bbolt.DB
	dataStateCloseErr    error
	nodeState            *nodeState
	dataJournalMu        sync.Mutex
	dataJournalErr       error
}

type managedGroup struct {
	retiring          atomic.Bool
	joinGate          *replicaJoinGate
	joinedMember      atomic.Bool
	membershipRouting atomic.Pointer[replicaMembershipRouting]
	plan              partitionPlan
	runner            *partition.Runner
	gate              *creationGate
	queueUID          queue.QueueUID
	closed            bool
}

type unreachableReport struct {
	scope raftplane.GroupScope
	peer  uint64
	epoch uint64
}

func Open(ctx context.Context, options Options) (*Runtime, error) {
	if ctx == nil {
		return nil, errors.New("Runtime Open context不能为空")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := options.Validate(); err != nil {
		return nil, err
	}
	if err := validateRuntimeInventoryForRole(options.DataDir, true); err != nil {
		return nil, err
	}
	if err := storage.ValidateDataFilesystem(options.DataDir); err != nil {
		return nil, err
	}
	if localMetaReplica(options) == 0 {
		if err := validateDataOnlyInventory(options.DataDir); err != nil {
			return nil, err
		}
	}
	state, err := openNodeState(options)
	if err != nil {
		return nil, err
	}
	if localMetaReplica(options) == 0 {
		if err := validateDataOnlyInventory(options.DataDir); err != nil {
			return nil, errors.Join(err, state.Close())
		}
	}
	var bootID [16]byte
	if _, err := rand.Read(bootID[:]); err != nil {
		return nil, errors.Join(fmt.Errorf("生成节点BootID失败: %w", err), state.Close())
	}
	runCtx, cancel := context.WithCancel(context.Background())
	r := &Runtime{options: cloneOptions(options), bootID: bootID, nodeState: state, claimBudget: partition.NewClaimBudget(), routes: newRouteRegistry(), ctx: runCtx, cancel: cancel, done: make(chan struct{}), coordDone: make(chan struct{}), unreachableDone: make(chan struct{}), openSlots: make(chan struct{}, 4), dataReadSlots: make(chan struct{}, int(maxNodeDataReads)), metaCapabilitySlots: make(chan struct{}, 2), dataServiceSlots: make(chan struct{}, 1), groups: make(map[logcodec.Scope]*managedGroup), unreachable: make(chan unreachableReport, 256), snapshotLastTick: make(map[logcodec.Scope]snapshotTickState)}
	closeDataState := func() error {
		if r.nodeState != nil {
			err := r.nodeState.Close()
			r.nodeState = nil
			r.dataState = nil
			return err
		}
		return nil
	}
	if localMetaReplica(options) == 0 {
		r.dataState = state.db
		if err := ctx.Err(); err != nil {
			cancel()
			return nil, errors.Join(err, closeDataState())
		}
	}
	if options.Public != nil {
		limits := partition.PublicAdmissionLimits()
		r.admissionLimits = &limits
		r.publishBudget = partition.NewPublishBudget()
		r.snapshotBudget = partition.NewSnapshotBudget()
	}
	if err := r.initializeSecurity(); err != nil {
		cancel()
		return nil, errors.Join(err, closeDataState())
	}
	go r.background()
	go r.snapshotMaintenance()
	if err := r.startNetworkAndMeta(ctx); err != nil {
		r.externalCancel()
		cancel()
		<-r.done
		return nil, errors.Join(err, closeDataState())
	}
	if localMetaReplica(options) == 0 {
		// 数据节点只通过受限自身布局协调分区，不创建本机Meta。
		go r.coordinator()
		go r.dataAuthorityWorker()
		go r.unreachableWorker()
		if err := r.startPublicObservation(); err != nil {
			closeCtx, closeCancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer closeCancel()
			return nil, errors.Join(err, r.Close(closeCtx))
		}
		if err := r.startPublicAPI(); err != nil {
			closeCtx, closeCancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer closeCancel()
			return nil, errors.Join(err, r.Close(closeCtx))
		}
		if err := ctx.Err(); err != nil {
			closeCtx, closeCancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer closeCancel()
			return nil, errors.Join(err, r.Close(closeCtx))
		}
		return r, nil
	}
	if err := r.startPublicObservation(); err != nil {
		// Close 需要 join 这些 Runtime worker；观测初始化失败时仍启动它们，
		// 随即由 Close 取消并真实等待退出。
		go r.unreachableWorker()
		go r.coordinator()
		go r.serviceWorker()
		closeCtx, closeCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer closeCancel()
		return nil, errors.Join(err, r.Close(closeCtx))
	}
	if err := r.startPublicAPI(); err != nil {
		go r.unreachableWorker()
		go r.coordinator()
		go r.serviceWorker()
		closeCtx, closeCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer closeCancel()
		return nil, errors.Join(err, r.Close(closeCtx))
	}
	go r.unreachableWorker()
	go r.coordinator()
	go r.serviceWorker()
	return r, nil
}

func cloneOptions(o Options) Options {
	o.CA = bytes.Clone(o.CA)
	o.Certificate = bytes.Clone(o.Certificate)
	o.Key = bytes.Clone(o.Key)
	o.MetaPeers = slices.Clone(o.MetaPeers)
	o.Peers = slices.Clone(o.Peers)
	if o.Public != nil {
		public := *o.Public
		if public.Observability != nil {
			observation := *public.Observability
			public.Observability = &observation
		}
		o.Public = &public
	}
	return o
}

func (r *Runtime) startNetworkAndMeta(ctx context.Context) error {
	connectionLimit := r.options.Limits.MaxConnections
	if connectionLimit == 0 {
		connectionLimit = raftplane.DefaultLimits().MaxConnections
	}
	budget, err := raftplane.NewConnectionBudget(connectionLimit)
	if err != nil {
		return err
	}
	r.budget = budget
	identity := r.options.RaftIdentity()
	identity.ConnectionBudget = budget
	identity.ResolveBootstrapPeer = r.resolveBootstrapPeer
	identity.ResolveDataPeer = r.routes.dataPeer
	identity.ResolveDataHandshakePeer = r.routes.dataHandshakePeer
	r.client, err = raftplane.NewClient(identity, r.options.Limits)
	if err != nil {
		budget.Close()
		return err
	}
	r.transport, err = raftplane.NewTransport(r.client, string(r.options.NodeUID), r.bootID, r.options.Limits, r.routes.resolve, r.routes.current)
	if err != nil {
		closeErr := r.client.Close(context.Background())
		budget.Close()
		return errors.Join(err, closeErr)
	}
	r.transport.SetUnreachableHandler(func(scope raftplane.GroupScope, peer, epoch uint64) {
		select {
		case r.unreachable <- unreachableReport{scope: scope, peer: peer, epoch: epoch}:
		default:
		}
	})
	// Listener先于Meta打开，INIT_PROBE可以在首个Meta组建期间完成。
	r.server, err = raftplane.Listen(identity, r.options.Limits, r.options.ListenAddress, r)
	if err != nil {
		transportErr := r.transport.Close(context.Background())
		clientErr := r.client.Close(context.Background())
		budget.Close()
		return errors.Join(err, transportErr, clientErr)
	}
	if localMetaReplica(r.options) == 0 {
		// 纯DATA不创建Meta目录或route；分区须由后续受信自身布局协调器打开。
		if err := ctx.Err(); err != nil {
			serverErr := r.server.Close(context.Background())
			transportErr := r.transport.Close(context.Background())
			clientErr := r.client.Close(context.Background())
			budget.Close()
			return errors.Join(err, serverErr, transportErr, clientErr)
		}
		return nil
	}
	catalog := r.options.initialCatalog()
	metaRunner, err := metaraft.Open(metaraft.Options{DataDir: filepath.Join(r.options.DataDir, "meta"), Identity: r.options.MetaIdentity(), Transport: r.transport.Meta(), ManagementAuthority: r.managementAuthority, BootstrapDigest: r.options.metaBootstrapDigest(), InitialCatalog: catalog, ElectionTick: r.options.RaftElectionTick})
	if err != nil {
		serverErr := r.server.Close(context.Background())
		transportErr := r.transport.Close(context.Background())
		clientErr := r.client.Close(context.Background())
		budget.Close()
		return errors.Join(err, serverErr, transportErr, clientErr)
	}
	r.meta.Store(metaRunner)
	if err := r.verifyAppliedInventory(ctx); err != nil {
		metaErr := metaRunner.Close(context.Background())
		serverErr := r.server.Close(context.Background())
		transportErr := r.transport.Close(context.Background())
		clientErr := r.client.Close(context.Background())
		budget.Close()
		return errors.Join(err, metaErr, serverErr, transportErr, clientErr)
	}
	r.refreshMetaRoute()
	return nil
}

func (r *Runtime) background() {
	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()
	defer close(r.done)
	for {
		select {
		case <-r.ctx.Done():
			return
		case <-ticker.C:
			r.refreshRoutes()
		}
	}
}

func (r *Runtime) refreshRoutes() {
	r.routeRefreshMu.Lock()
	defer r.routeRefreshMu.Unlock()
	r.refreshMetaRoute()
	r.groupsMu.RLock()
	groups := make([]*managedGroup, 0, len(r.groups))
	for _, group := range r.groups {
		groups = append(groups, group)
	}
	r.groupsMu.RUnlock()
	for _, group := range groups {
		status := group.runner.Status()
		scope := groupRouteScope(group.plan.scope)
		if group.retiring.Load() || !r.isGroupOpen(group) {
			r.routes.remove(scope)
			continue
		}
		if group.joinGate != nil {
			member := false
			for _, ids := range [][]uint64{status.ConfState.Voters, status.ConfState.VotersOutgoing, status.ConfState.Learners, status.ConfState.LearnersNext} {
				member = member || slices.Contains(ids, group.plan.identity.ReplicaID)
			}
			if !member {
				if !status.Enabled || group.joinedMember.Load() {
					r.routes.remove(scope)
				}
				continue
			}
			group.joinedMember.Store(true)
		}
		bindings := make(map[uint64]string, len(group.plan.bindings))
		for _, binding := range group.plan.bindings {
			bindings[binding.ReplicaID] = binding.NodeUID
		}
		peers := group.plan.peers
		if prepared := group.membershipRouting.Load(); prepared != nil {
			var err error
			bindings, peers, err = prepared.forConfiguration(status.ConfState)
			if err != nil {
				r.routes.remove(scope)
				continue
			}
		}
		if !status.Enabled || r.routes.publish(scope, status.ConfState, bindings, status.RunID, status.Epoch, peers...) != nil {
			r.routes.remove(scope)
		} else if group.joinGate != nil {
			group.joinGate.stop()
		}
	}
}

func (r *Runtime) refreshMetaRoute() {
	metaRunner := r.meta.Load()
	if metaRunner == nil {
		return
	}
	scope := raftplane.GroupScope{Kind: "META", ClusterUID: string(r.options.ClusterUID), MetaGroupUID: string(r.options.MetaGroupUID)}
	status := metaRunner.Status()
	bindings := make(map[uint64]string, len(r.options.MetaPeers))
	for _, peer := range r.options.MetaPeers {
		bindings[peer.ReplicaID] = string(peer.NodeUID)
	}
	if !status.Enabled || !sameReplicaIDs(status.ConfState.Voters, replicaIDs(r.options.MetaPeers)) || r.routes.publish(scope, status.ConfState, bindings, status.RunID, status.Epoch) != nil {
		r.routes.remove(scope)
	}
}

func groupRouteScope(scope logcodec.Scope) raftplane.GroupScope {
	return raftplane.GroupScope{Kind: "DATA", ClusterUID: scope.ClusterUID, QueueUID: scope.QueueUID, PartitionUID: scope.PartitionUID, OwnerGroupUID: scope.OwnerGroupUID}
}

func replicaIDs(peers []metastore.Peer) []uint64 {
	ids := make([]uint64, len(peers))
	for index, peer := range peers {
		ids[index] = peer.ReplicaID
	}
	return ids
}

func sameReplicaIDs(a, b []uint64) bool {
	if len(a) != len(b) {
		return false
	}
	left, right := slices.Clone(a), slices.Clone(b)
	slices.Sort(left)
	slices.Sort(right)
	return slices.Equal(left, right)
}

func (r *Runtime) unreachableWorker() {
	defer close(r.unreachableDone)
	for {
		select {
		case <-r.ctx.Done():
			return
		case report := <-r.unreachable:
			ctx, cancel := context.WithTimeout(r.ctx, time.Second)
			if metaRunner := r.meta.Load(); report.scope.Kind == "META" && metaRunner != nil {
				_ = metaRunner.ReportUnreachable(ctx, report.peer, report.epoch)
			} else if report.scope.Kind == "DATA" {
				if group := r.groupByRouteScope(report.scope); group != nil {
					_ = group.runner.ReportUnreachable(ctx, report.peer, report.epoch)
				}
			}
			cancel()
		}
	}
}

func (r *Runtime) groupByRouteScope(scope raftplane.GroupScope) *managedGroup {
	key := logcodec.Scope{ClusterUID: scope.ClusterUID, QueueUID: scope.QueueUID, PartitionUID: scope.PartitionUID, OwnerGroupUID: scope.OwnerGroupUID}
	r.groupsMu.RLock()
	defer r.groupsMu.RUnlock()
	return r.groups[key]
}

func (r *Runtime) Close(ctx context.Context) error {
	if r == nil {
		return nil
	}
	if ctx == nil {
		return errors.New("Runtime Close context不能为空")
	}
	r.closeMu.Lock()
	defer r.closeMu.Unlock()
	if !r.publicClosed {
		if public := r.public.Load(); public != nil {
			if err := public.Close(ctx); err != nil {
				return err
			}
		}
		r.publicClosed = true
	}
	if !r.observerClosed {
		if err := r.closePublicObservation(ctx); err != nil {
			return err
		}
		r.observerClosed = true
	}
	if r.serviceDone != nil {
		if _, err := r.sealExternalAndJoin(ctx); err != nil && ctx.Err() != nil {
			// Close只依赖本地封口和真实join，不依赖Meta提交停止回执。
			// Seal无法生成可签证明时helper仍已排空本地活动，可继续收拢资源。
			return err
		}
	}
	r.operationMu.Lock()
	r.operationsClosed = true
	r.closing.Store(true)
	r.operationMu.Unlock()
	// 先拒绝新操作并停止后台协调器，再逐层收拢网络和runner。
	r.cancel()
	if r.externalCancel != nil {
		r.externalCancel()
	}
	if !r.serverClosed {
		if r.server != nil {
			if err := r.server.Close(ctx); err != nil {
				return err
			}
		}
		r.serverClosed = true
	}
	select {
	case <-r.done:
	case <-ctx.Done():
		return ctx.Err()
	}
	select {
	case <-r.coordDone:
	case <-ctx.Done():
		return ctx.Err()
	}
	select {
	case <-r.unreachableDone:
	case <-ctx.Done():
		return ctx.Err()
	}
	if r.serviceDone != nil {
		select {
		case <-r.serviceDone:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	if err := r.waitOperations(ctx); err != nil {
		return err
	}
	// 网络和来源stream worker真实退出后，才关闭它们仍可能借用的runner。
	if !r.transportClosed {
		if r.transport != nil {
			if err := r.transport.Close(ctx); err != nil {
				return err
			}
		}
		r.transportClosed = true
	}
	if !r.clientClosed {
		if r.client != nil {
			if err := r.client.Close(ctx); err != nil {
				return err
			}
		}
		r.clientClosed = true
	}
	if !r.budgetClosed {
		if r.budget != nil {
			r.budget.Close()
		}
		r.budgetClosed = true
	}

	// 尽量关闭每个已知runner；单个失败不应让后续安全清理永久失去机会。
	r.operationMu.Lock()
	orphans := append([]*partition.Runner(nil), r.orphanRunners...)
	operationErr := r.operationErr
	r.operationMu.Unlock()
	var cleanupErr error
	remainingOrphans := make([]*partition.Runner, 0, len(orphans))
	for _, runner := range orphans {
		if err := runner.Close(ctx); err != nil {
			cleanupErr = errors.Join(cleanupErr, err)
			remainingOrphans = append(remainingOrphans, runner)
		}
	}
	r.operationMu.Lock()
	r.orphanRunners = remainingOrphans
	r.operationMu.Unlock()
	r.groupsMu.RLock()
	groups := make([]*managedGroup, 0, len(r.groups))
	for _, group := range r.groups {
		groups = append(groups, group)
	}
	r.groupsMu.RUnlock()
	for _, group := range groups {
		r.groupsMu.RLock()
		closed := group.closed
		r.groupsMu.RUnlock()
		if closed {
			continue
		}
		group.gate.stop()
		if group.joinGate != nil {
			group.joinGate.stop()
		}
		if err := group.runner.Close(ctx); err != nil {
			cleanupErr = errors.Join(cleanupErr, err)
		} else {
			r.groupsMu.Lock()
			group.closed = true
			r.groupsMu.Unlock()
		}
	}
	if !r.metaClosed {
		if metaRunner := r.meta.Load(); metaRunner != nil {
			if err := metaRunner.Close(ctx); err != nil {
				cleanupErr = errors.Join(cleanupErr, err)
			} else {
				r.metaClosed = true
			}
		} else {
			r.metaClosed = true
		}
	}
	if operationErr == nil && cleanupErr == nil && r.nodeState != nil {
		// 最终Close前的超时或清理失败仍持锁；native Close报错不能推定锁状态。
		if r.dataStateCloseErr != nil {
			cleanupErr = errors.Join(cleanupErr, r.dataStateCloseErr)
		} else if err := r.nodeState.Close(); err != nil {
			r.dataStateCloseErr = fmt.Errorf("统一节点状态库关闭结果不明: %w", err)
			cleanupErr = errors.Join(cleanupErr, r.dataStateCloseErr)
		} else {
			r.dataState = nil
			r.nodeState = nil
		}
	}
	return errors.Join(operationErr, cleanupErr)
}

func (r *Runtime) beginOperation(ctx context.Context) (func(), error) {
	if ctx == nil {
		return nil, errors.New("Runtime context不能为空")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if r == nil {
		return nil, metaraft.ErrClosed
	}
	r.operationMu.Lock()
	defer r.operationMu.Unlock()
	if r.operationsClosed || r.closing.Load() {
		return nil, metaraft.ErrClosed
	}
	r.operations.Add(1)
	return r.operations.Done, nil
}

func (r *Runtime) waitOperations(ctx context.Context) error {
	done := make(chan struct{})
	go func() { r.operations.Wait(); close(done) }()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (r *Runtime) runtimeContext(ctx context.Context) (context.Context, context.CancelFunc) {
	derived, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(r.ctx, cancel)
	return derived, func() { stop(); cancel() }
}

func (r *Runtime) BootID() [16]byte {
	if r == nil {
		return [16]byte{}
	}
	return r.bootID
}

func (r *Runtime) MetaStatus() metaraft.Status {
	if r == nil || r.meta.Load() == nil {
		return metaraft.Status{}
	}
	return r.meta.Load().Status()
}

func (r *Runtime) ProposeMeta(ctx context.Context, command meta.Command) (metaraft.Proposal, error) {
	done, err := r.beginOperation(ctx)
	if err != nil {
		return metaraft.Proposal{}, err
	}
	// 目录启用和节点登记仍需后续运行时迁移及全部 Meta voter 的能力门禁。
	if command.Kind == meta.CmdEnableControlCatalog || command.Kind == meta.CmdEnrollDataNode {
		done()
		return metaraft.Proposal{}, metaraft.ErrNotAdmitted
	}
	ctx, cancel := r.runtimeContext(ctx)
	runner := r.meta.Load()
	if runner == nil {
		cancel()
		done()
		return metaraft.Proposal{}, metaraft.ErrClosed
	}
	proposal, err := runner.Propose(ctx, command)
	if err != nil {
		cancel()
		done()
		return metaraft.Proposal{}, err
	}
	// Propose返回时提议仍可能等待复制；让其context与操作预算活到真实结果。
	result := make(chan metaraft.Outcome, 1)
	go func() {
		defer done()
		defer cancel()
		outcome, ok := <-proposal.Done
		if ok {
			result <- outcome
		}
		close(result)
	}()
	return metaraft.Proposal{Origin: proposal.Origin, Done: result}, nil
}

func (r *Runtime) ReadMeta(ctx context.Context, query metastore.Query) (metaraft.ReadProof, error) {
	done, err := r.beginOperation(ctx)
	if err != nil {
		return metaraft.ReadProof{}, err
	}
	defer done()
	ctx, cancel := r.runtimeContext(ctx)
	defer cancel()
	runner := r.meta.Load()
	if runner == nil {
		return metaraft.ReadProof{}, metaraft.ErrClosed
	}
	var requestID [16]byte
	if _, err := rand.Read(requestID[:]); err != nil {
		return metaraft.ReadProof{}, err
	}
	return runner.ReadLinearizable(ctx, metaraft.ReadRequest{RequestID: requestID, Query: query})
}

func (r *Runtime) ReconcileQueue(ctx context.Context, uid queue.QueueUID) error {
	done, err := r.beginOperation(ctx)
	if err != nil {
		return err
	}
	defer done()
	operationCtx, cancel := r.runtimeContext(ctx)
	defer cancel()
	return r.reconcileQueue(operationCtx, uid)
}

func (r *Runtime) Propose(ctx context.Context, scope logcodec.Scope, command queue.Command) (partition.Proposal, error) {
	done, err := r.beginOperation(ctx)
	if err != nil {
		return partition.Proposal{}, err
	}
	ctx, cancel := r.runtimeContext(ctx)
	group := r.group(scope)
	if group == nil || r.closing.Load() {
		cancel()
		done()
		return partition.Proposal{}, partition.ErrNotReady
	}
	proposal, err := group.runner.Propose(ctx, command)
	if err != nil {
		cancel()
		done()
		return partition.Proposal{}, err
	}
	result := make(chan partition.Outcome, 1)
	go func() {
		defer done()
		defer cancel()
		outcome, ok := <-proposal.Done
		if ok {
			result <- outcome
		}
		close(result)
	}()
	return partition.Proposal{Origin: proposal.Origin, Done: result}, nil
}

func (r *Runtime) DataStatus(scope logcodec.Scope) (partition.Status, bool) {
	group := r.group(scope)
	if group == nil {
		return partition.Status{}, false
	}
	return group.runner.Status(), true
}

func (r *Runtime) ReadBody(ctx context.Context, scope logcodec.Scope, id queue.EntryID) ([]byte, error) {
	done, err := r.beginOperation(ctx)
	if err != nil {
		return nil, err
	}
	defer done()
	ctx, cancel := r.runtimeContext(ctx)
	defer cancel()
	group := r.group(scope)
	if group == nil || r.closing.Load() {
		return nil, partition.ErrNotReady
	}
	return group.runner.ReadBody(ctx, id)
}

func (r *Runtime) CreateSnapshot(ctx context.Context, scope logcodec.Scope) (storage.SnapshotManifest, error) {
	done, err := r.beginOperation(ctx)
	if err != nil {
		return storage.SnapshotManifest{}, err
	}
	defer done()
	ctx, cancel := r.runtimeContext(ctx)
	defer cancel()
	group := r.group(scope)
	if group == nil || r.closing.Load() {
		return storage.SnapshotManifest{}, partition.ErrNotReady
	}
	manifest, err := group.runner.CreateSnapshot(ctx, partition.DefaultSnapshotCandidateLimits())
	if err != nil {
		return storage.SnapshotManifest{}, err
	}
	if err = group.runner.Compact(ctx, manifest.Index); err != nil {
		return storage.SnapshotManifest{}, err
	}
	return manifest, nil
}

func (r *Runtime) group(scope logcodec.Scope) *managedGroup {
	if r == nil || scope.ClusterUID != string(r.options.ClusterUID) {
		return nil
	}
	r.groupsMu.RLock()
	defer r.groupsMu.RUnlock()
	return r.groups[scope]
}

func (r *Runtime) ValidatePeer(_ context.Context, peer string, header raftplane.Header) error {
	if r == nil || r.closing.Load() || header.ToNode != string(r.options.NodeUID) || header.FromNode != peer || header.From == 0 || header.To == 0 {
		return errors.New("Raft peer与本机静态身份不匹配")
	}
	if header.Scope.Kind == "META" && (header.MetaBootstrapDigest == ([32]byte{}) || header.MetaBootstrapDigest != r.options.metaBootstrapDigest()) {
		return errors.New("Meta启动清单摘要不匹配")
	}
	if err := validateGroupScope(header.Scope); err != nil {
		return err
	}
	route, ok := r.routes.resolve(header.Scope)
	if !ok || route.Bindings[header.From] != peer || route.Bindings[header.To] != string(r.options.NodeUID) {
		return errors.New("scope不属于已应用的actual ConfState成员route")
	}
	return nil
}

func (r *Runtime) Step(ctx context.Context, peer string, header raftplane.Header, message raftpb.Message) error {
	done, err := r.beginOperation(ctx)
	if err != nil {
		return err
	}
	defer done()
	ctx, cancel := r.runtimeContext(ctx)
	defer cancel()
	if err := r.ValidatePeer(ctx, peer, header); err != nil {
		return err
	}
	if message.From != header.From || message.To != header.To {
		return errors.New("Raft message与Header from/to不一致")
	}
	if header.Scope.Kind == "META" {
		metaRunner := r.meta.Load()
		if metaRunner == nil {
			return errors.New("Meta runner尚未打开")
		}
		return metaRunner.StepPeer(ctx, metaraft.PeerContext{NodeUID: meta.NodeUID(peer), ClusterUID: meta.ClusterUID(header.Scope.ClusterUID), MetaGroupUID: meta.MetaGroupUID(header.Scope.MetaGroupUID)}, message)
	}
	group := r.groupByRouteScope(header.Scope)
	if group == nil {
		return errors.New("data group已关闭")
	}
	return group.runner.StepPeer(ctx, partition.PeerContext{NodeUID: peer, Scope: group.plan.scope}, message)
}

func (r *Runtime) Control(ctx context.Context, peer string, header raftplane.Header, request raftplane.ControlRequest) (raftplane.ControlResponse, error) {
	done, err := r.beginOperation(ctx)
	if err != nil {
		return raftplane.ControlResponse{}, err
	}
	defer done()
	ctx, cancel := r.runtimeContext(ctx)
	defer cancel()
	if r == nil || r.closing.Load() || header.Scope.Kind != "META" || header.Scope.ClusterUID != string(r.options.ClusterUID) || header.Scope.MetaGroupUID != string(r.options.MetaGroupUID) || header.ToNode != string(r.options.NodeUID) || header.FromNode != peer || !r.staticMetaPair(header.From, header.To, peer) {
		return raftplane.ControlResponse{}, errors.New("control静态Meta绑定无效")
	}
	if header.MetaBootstrapDigest == ([32]byte{}) || header.MetaBootstrapDigest != r.options.metaBootstrapDigest() {
		return raftplane.ControlResponse{}, errors.New("Meta启动清单摘要不匹配")
	}
	response := raftplane.ControlResponse{Nonce: request.Nonce, BootID: r.bootID}
	if request.Kind == raftplane.ControlInitProbe {
		if r.sessionSigner == nil {
			return raftplane.ControlResponse{}, errors.New("INIT_PROBE缺少当前服务签名器")
		}
		init, err := r.localInitReceipt(ctx, request.Nonce)
		if err != nil {
			return raftplane.ControlResponse{}, err
		}
		if string(init.NodeUID) != header.ToNode {
			return raftplane.ControlResponse{}, errors.New("INIT回执NodeUID与Header.ToNode不匹配")
		}
		response.Init = &init
		response.ServicePublicKey = r.sessionSigner.PublicKey()
		return response, nil
	}
	if r.meta.Load() == nil {
		return raftplane.ControlResponse{}, errors.New("Meta runner尚未打开")
	}
	if err := r.ValidatePeer(ctx, peer, header); err != nil {
		return raftplane.ControlResponse{}, err
	}
	return r.controlMeta(ctx, peer, header, request)
}

func (r *Runtime) staticMetaPair(from, to uint64, peer string) bool {
	var fromNode, toNode string
	for _, item := range r.options.MetaPeers {
		if item.ReplicaID == from {
			fromNode = string(item.NodeUID)
		}
		if item.ReplicaID == to {
			toNode = string(item.NodeUID)
		}
	}
	return fromNode == peer && toNode == string(r.options.NodeUID)
}

func (r *Runtime) ReceiveSnapshot(ctx context.Context, peer string, header raftplane.Header, message raftpb.Message, source partition.SnapshotSource) error {
	done, err := r.beginOperation(ctx)
	if err != nil {
		return err
	}
	defer done()
	ctx, cancel := r.runtimeContext(ctx)
	defer cancel()
	if err := r.ValidatePeer(ctx, peer, header); err != nil {
		return err
	}
	if header.Scope.Kind != "DATA" {
		return errors.New("MetaRaft不接受快照网络传输")
	}
	group := r.groupByRouteScope(header.Scope)
	if group == nil {
		return errors.New("snapshot target group不存在")
	}
	if snapshotProgress != nil {
		ctx = storage.WithSnapshotProgress(ctx, func(phase string) error { return snapshotProgress(group.plan.scope, phase) })
	}
	return group.runner.ReceivePeerSnapshot(ctx, partition.PeerContext{NodeUID: peer, Scope: group.plan.scope}, message, source)
}

var _ raftplane.Handler = (*Runtime)(nil)
