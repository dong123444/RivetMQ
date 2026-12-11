package partition

import (
	"crypto/sha256"
	"errors"
	"sync"
	"sync/atomic"
	"time"

	"github.com/dong123444/RivetMQ/internal/apicontract"
	"github.com/dong123444/RivetMQ/internal/auth"
	"github.com/dong123444/RivetMQ/internal/dataquery"
	"github.com/dong123444/RivetMQ/internal/queue"
	"github.com/dong123444/RivetMQ/internal/storage"
	"go.etcd.io/raft/v3"
)

const dataReadBeforeServiceReleasePoint storage.Point = "before_data_read_service_release"

const dataReadBeforeBodyReferencePoint storage.Point = "before_data_read_body_reference"
const dataReadBeforeBodyReleasePoint storage.Point = "before_data_read_body_release"

type serviceReadPhase uint8

const (
	serviceReadQuery serviceReadPhase = iota
	serviceReadAuthority
	serviceReadBodyLoad
	serviceReadBodyRelease
	serviceReadClaimRelease
	serviceReadInternalBody
	serviceReadCapability
	serviceReadRetirementFence
)

// 仅owner调用；阶段交接可先归还额度，defer再次调用不会重复归还。
func (r *Runner) releaseServiceReadIO(read *serviceReadIO) {
	if read.readerHeld {
		r.options.ClaimBudget.releaseReader()
		read.readerHeld = false
	}
	if read.admission != nil {
		r.releaseClaimPreparation(read.admission.prepared)
		read.admission = nil
	}
	if read.body != nil {
		clear(read.body.data)
		r.options.ClaimBudget.releaseBytes(read.body.charge)
		read.body = nil
	}
	if read.query != nil {
		if read.query.phase == serviceReadClaimRelease {
			pending := read.query.pending
			pc := pending.claim
			pc.releaseIO = false
			if proposal, ok := r.pending[pc.origin]; ok && r.claimPending[pc.origin] == pc {
				r.releasePending(pc.origin, proposal)
			} else {
				r.releaseClaimSensitiveBudget(pc)
			}
			pending.claim, pending.outcome = nil, apicontract.ClaimOutcome{}
			pending.request.reply = nil
		}
		read.query.value = dataquery.Value{}
		read.query = nil
	}
}

func (r *Runner) observeServiceReadSource(read *serviceReadIO) error {
	if read.request.serviceReadExecution == nil {
		return auth.ErrAuthorityUnavailable
	}
	query := read.query
	query.source = &serviceReadSourceObservation{execution: *read.request.serviceReadExecution, stamp: read.stamp}
	var err error
	query.source.current, err = query.state.ServiceExecutionCurrent(query.source.execution)
	return err
}

func (r *Runner) runServiceBodyLoadIO(read *serviceReadIO) {
	if read.query.phase != serviceReadInternalBody {
		read.err = r.observeServiceReadSource(read)
		if read.err != nil || !read.query.source.current {
			return
		}
	}
	ref, found, err := read.query.state.TaskBodyReference(read.request.entryID)
	if err != nil {
		read.err = err
		return
	}
	read.body.missing = !found
	if !found {
		return
	}
	read.pin, err = read.catalog.Protect(storage.BodyPinReader, [][16]byte{ref.SegmentID})
	if err != nil {
		if errors.Is(err, storage.ErrBodyCatalogUnavailable) {
			read.err = auth.ErrAuthorityUnavailable
		} else if errors.Is(err, storage.ErrBodyCatalogLimit) {
			read.err = ErrNotAdmitted
		} else {
			read.err = &storage.Fault{Code: storage.FaultIO, Cause: err}
		}
		return
	}
	charge := max(ref.Length, 1)
	if !r.options.ClaimBudget.acquireBytes(charge) {
		read.err = ErrNotAdmitted
		return
	}
	read.body.charge += charge
	read.body.data, err = read.store.Read(ref)
	if err != nil {
		read.err = &storage.Fault{Code: storage.FaultIO, Cause: err}
		return
	}
	if uint64(len(read.body.data)) != ref.Length {
		read.err = &storage.Fault{Code: storage.FaultCorrupt, Cause: errors.New("正文长度与持久引用不一致")}
		return
	}
	if read.hook != nil {
		read.hook()
	}
}

// serviceReadNeedsFreshQuorum将敏感结果统一送入本次请求自己的ReadIndex。
// Query.Validate先拒绝未知kind；这里只允许不含任务内容的状态摘要走本地Eventual路径。
func serviceReadNeedsFreshQuorum(kind dataquery.Kind) bool {
	return kind != dataquery.KindPartitionStatus
}

type pendingServiceBodyRead struct {
	data    []byte
	charge  uint64
	missing bool
}

// 以既有节点共享预算身份划分并发槽，最后一项真实退出即移除登记。
// 不改变ClaimBudget的字段和已有调用接口，也不累积空闲节点记录。
var serviceReaderBudget = struct {
	sync.Mutex
	active map[*ClaimBudget]uint64
}{active: make(map[*ClaimBudget]uint64)}

func (b *ClaimBudget) acquireReader() bool {
	if b == nil {
		return false
	}
	serviceReaderBudget.Lock()
	defer serviceReaderBudget.Unlock()
	if serviceReaderBudget.active[b] >= dataReadCapacity {
		return false
	}
	serviceReaderBudget.active[b]++
	return true
}

func (b *ClaimBudget) releaseReader() {
	serviceReaderBudget.Lock()
	defer serviceReaderBudget.Unlock()
	if count := serviceReaderBudget.active[b]; count > 1 {
		serviceReaderBudget.active[b] = count - 1
	} else {
		delete(serviceReaderBudget.active, b)
	}
}

type serviceReadIO struct {
	id           [16]byte
	request      ownerRequest
	resource     auth.ResourceRequest
	store        *storage.BodyStore
	catalog      *storage.BodyCatalog
	pin          storage.BodyProtection
	operation    *storage.DirectoryOperation
	body         *pendingServiceBodyRead
	term         uint64
	session      uint64
	hook         func()
	started      atomic.Int64
	err          error
	query        *serviceQueryReadIO
	stamp        serviceReadStamp
	readerHeld   bool
	claimChanged bool // 只由owner写读；工作线程不访问
	admission    *claimAdmissionIO
}

// 所有观察固定分区版本。服务来源读取还固定该节点最近一次持久授权变更的位置。
type serviceReadStamp struct {
	partitionVersion uint64
	nodeUID          string
	nodeChangeIndex  uint64
}

type serviceReadSourceObservation struct {
	execution queue.ServiceExecution
	stamp     serviceReadStamp
	current   bool
}

func (r *Runner) advanceServiceReadFenceVersion() {
	// 0是永久失效哨兵；溢出后不能重新回到1复用旧观察。
	if r.serviceReadFenceVersion == ^uint64(0) {
		r.serviceReadFenceVersion = 0
	} else if r.serviceReadFenceVersion != 0 {
		r.serviceReadFenceVersion++
	}
}

func (r *Runner) validateServiceReadSource(execution queue.ServiceExecution, observation *serviceReadSourceObservation) error {
	if observation == nil || !observation.current || observation.execution != execution || observation.stamp.nodeUID != execution.Token.NodeUID || !r.serviceReadStampCurrent(observation.stamp) {
		return auth.ErrAuthorityUnavailable
	}
	return nil
}

func (r *Runner) serviceReadStampCurrent(stamp serviceReadStamp) bool {
	return stamp.partitionVersion != 0 && stamp.partitionVersion == r.serviceReadFenceVersion &&
		stamp.nodeChangeIndex == r.serviceReadNodeChanges[stamp.nodeUID]
}

// 与QueryData既有非状态查询的2MiB扫描上限对应，打开事务前预留工作额度。
// 这是在途扫描/结果额度，不把它宣称为整个Go堆内存分配的精确上限。
const serviceQueryReadBytes = uint64(2 << 20)

func localPartitionStatusRead(request ownerRequest) bool {
	return request.query.Kind == dataquery.KindPartitionStatus && request.query.Consistency == dataquery.ConsistencyEventual
}

func (r *Runner) startLocalStatusRead(request ownerRequest, resource auth.ResourceRequest) ownerReply {
	id, err := randomNonzeroReadID()
	if err != nil {
		return ownerReply{err: err}
	}
	status := r.node.Status()
	pending := &pendingDataRead{request: request, resource: resource, proof: DataReadProof{Scope: r.identity.Scope, ReplicaID: r.identity.ReplicaID, RunID: r.directory.RunID(), RequestID: id, RuntimeEpoch: request.epoch, ObservedTerm: status.Term, LeaderSession: r.session, Consistency: request.query.Consistency}}
	return r.startServiceQueryReadIO(pending)
}

type serviceQueryReadIO struct {
	pending         *pendingDataRead
	state           *storage.StateStore
	meta            storage.StateMeta
	queue           queue.QueueState
	value           dataquery.Value
	hook            storage.Hook
	phase           serviceReadPhase
	source          *serviceReadSourceObservation
	claimResults    []queue.Result
	claimHashes     []queue.TokenHash
	claimCurrent    bool
	capability      *ServiceCapabilityObservation
	retirementFence *queue.ServiceFenceRecord
}

// 仅成功应用到同一任务的命令使观察失效；无关发布和其他任务不影响该投递。
// 授权和生命周期变化另由读取版本及运行代次收敛。
func (r *Runner) invalidateServiceClaimLease(result queue.Result) {
	if result.Code != queue.CodeApplied || result.EntryID == (queue.EntryID{}) {
		return
	}
	r.serviceReadMu.Lock()
	defer r.serviceReadMu.Unlock()
	for _, read := range r.serviceReads {
		if admission := read.admission; admission != nil && admission.phase == claimReadBodies {
			for _, candidate := range admission.prepared.candidates {
				if candidate.Task.ID == result.EntryID {
					read.claimChanged = true
					break
				}
			}
		}
		if read.query == nil || read.query.phase != serviceReadClaimRelease {
			continue
		}
		for _, expected := range read.query.claimResults {
			if expected.EntryID == result.EntryID {
				read.claimChanged = true
				break
			}
		}
	}
}

func (r *Runner) serviceReadCount() int {
	r.serviceReadMu.Lock()
	defer r.serviceReadMu.Unlock()
	return len(r.serviceReads)
}

func (r *Runner) serviceReadsBusy() bool { return r.serviceReadCount() != 0 }

func (r *Runner) startServiceQueryReadIO(pending *pendingDataRead) ownerReply {
	return r.startServiceQueryReadTask(pending, serviceReadQuery)
}

func (r *Runner) startServiceAuthorityReadIO(request ownerRequest) ownerReply {
	if r.options.AuthGate == nil {
		return ownerReply{err: auth.ErrAuthorityUnavailable}
	}
	if err := r.options.AuthGate.CheckSession(request.session); err != nil {
		return ownerReply{err: err}
	}
	status := r.node.Status()
	if !r.runtime.enabled.Load() || !localPartitionStatusRead(request) && (status.RaftState != raft.StateLeader || !r.timerReady || r.session == 0) {
		return ownerReply{err: ErrNotLeader}
	}
	if len(r.dataReads)+r.serviceReadCount() >= dataReadCapacity || len(r.dataReadReservations)+r.serviceReadCount() >= dataReadCapacity {
		return ownerReply{err: ErrNotAdmitted}
	}
	id, err := randomNonzeroReadID()
	if err != nil {
		return ownerReply{err: err}
	}
	pending := &pendingDataRead{request: request, proof: DataReadProof{RequestID: id, ObservedTerm: status.Term, LeaderSession: r.session, RuntimeEpoch: request.epoch}}
	return r.startServiceQueryReadTask(pending, serviceReadAuthority)
}

func (r *Runner) startServiceQueryReadTask(pending *pendingDataRead, phase serviceReadPhase) ownerReply {
	if phase == serviceReadBodyRelease && pending.body == nil {
		return ownerReply{err: auth.ErrAuthorityUnavailable}
	}
	if !r.options.ClaimBudget.acquireReader() {
		return ownerReply{err: ErrNotAdmitted}
	}
	buffer := pending.body
	// Claim 的候选查询已退出，重用本次投递仍持有的元数据预算做返回前校验。
	statusRead := phase == serviceReadQuery && pending.request.query.Kind == dataquery.KindPartitionStatus
	reserve := !statusRead && phase != serviceReadBodyRelease && phase != serviceReadClaimRelease
	if reserve {
		if !r.options.ClaimBudget.acquireBytes(serviceQueryReadBytes) {
			r.options.ClaimBudget.releaseReader()
			return ownerReply{err: ErrNotAdmitted}
		}
		buffer = &pendingServiceBodyRead{charge: serviceQueryReadBytes}
	}
	operation, err := r.directory.AcquireOperation()
	if err != nil {
		if reserve {
			r.options.ClaimBudget.releaseBytes(serviceQueryReadBytes)
		}
		r.options.ClaimBudget.releaseReader()
		return ownerReply{err: err}
	}
	read := &serviceReadIO{id: pending.proof.RequestID, request: pending.request, resource: pending.resource, store: r.body, catalog: r.catalog, operation: operation, body: buffer, term: pending.proof.ObservedTerm, session: pending.proof.LeaderSession, hook: r.bodyReadReleaseHook, query: &serviceQueryReadIO{pending: pending, state: r.state, hook: r.options.Hook, phase: phase}}
	if phase == serviceReadCapability {
		control := pending.request.capabilityRead
		read.query.capability = &ServiceCapabilityObservation{Nonce: control.nonce, Input: control.input}
	}
	if phase == serviceReadClaimRelease {
		for _, delivery := range pending.outcome.Deliveries {
			read.query.claimResults = append(read.query.claimResults, delivery.Result())
			raw := delivery.RawToken()
			read.query.claimHashes = append(read.query.claimHashes, queue.TokenHash(sha256.Sum256(raw)))
			clear(raw)
		}
		if pending.request.authorized {
			execution := pending.claim.execution
			read.request.serviceReadExecution = &execution
		}
		pending.claim.releaseIO = true
	}
	r.launchServiceReadIO(read)
	return ownerReply{deferred: true}
}

func (r *Runner) launchServiceReadIO(read *serviceReadIO) {
	request := read.request
	nodeUID := string(request.session.ServiceNodeUID())
	switch {
	case request.serviceReadExecution != nil:
		nodeUID = request.serviceReadExecution.Token.NodeUID
	case request.capabilityRead != nil:
		nodeUID = request.capabilityRead.input.Fence.Token.NodeUID
	case request.retirementRead != nil:
		nodeUID = request.retirementRead.node
	}
	read.stamp = serviceReadStamp{partitionVersion: r.serviceReadFenceVersion, nodeUID: nodeUID, nodeChangeIndex: r.serviceReadNodeChanges[nodeUID]}
	read.readerHeld = true
	started := max(int64(r.runtime.clock.Now()), 0)
	if started == int64(^uint64(0)>>1) {
		started--
	}
	read.started.Store(started + 1)
	r.serviceReadMu.Lock()
	r.serviceReads[read.id] = read
	r.serviceReadMu.Unlock()
	r.serviceReadWorkers.Add(1)
	go r.runServiceReadIO(read)
}

// worker只持有已捕获的不可变引用，不读取或更改RawNode、当前store或owner在途表。
func (r *Runner) runServiceReadIO(read *serviceReadIO) {
	defer r.serviceReadWorkers.Done()
	if err := read.request.ctx.Err(); err != nil {
		read.err = err
	} else if read.admission != nil {
		r.runClaimAdmissionIO(read)
	} else if read.query == nil {
		read.err = auth.ErrAuthorityUnavailable
	} else {
		r.runServiceQueryReadIO(read)
	}
	if read.pin != (storage.BodyProtection{}) && errors.Is(read.err, storage.ErrBodyGCUnknown) {
		read.err = errors.Join(read.err, read.catalog.Freeze(read.pin), read.catalog.BlockGC(), read.operation.Freeze(read.err))
	} else if read.pin != (storage.BodyProtection{}) {
		if err := read.catalog.Release(read.pin); err != nil {
			read.err = &storage.Fault{Code: storage.FaultIO, Cause: errors.Join(read.err, err, read.catalog.Freeze(read.pin), read.catalog.BlockGC(), read.operation.Freeze(err))}
		} else if err := read.operation.Close(); err != nil {
			read.err = &storage.Fault{Code: storage.FaultIO, Cause: errors.Join(read.err, err, read.catalog.BlockGC(), read.operation.Freeze(err))}
		}
	} else if err := read.operation.Close(); err != nil {
		read.err = &storage.Fault{Code: storage.FaultIO, Cause: errors.Join(read.err, err, read.operation.Freeze(err))}
	}
	read.started.Store(0)
	// 完成槽覆盖全部在途工作，关闭等待不依赖owner继续接收。
	r.serviceReadDone <- read
}

func (r *Runner) runServiceQueryReadIO(read *serviceReadIO) {
	query := read.query
	if query.hook != nil {
		point := dataReadBeforeQueryPoint
		if query.phase == serviceReadAuthority {
			point = dataReadBeforeAuthorityViewPoint
		}
		if query.phase == serviceReadBodyLoad || query.phase == serviceReadInternalBody {
			point = dataReadBeforeBodyReferencePoint
		}
		if query.phase == serviceReadBodyRelease {
			point = dataReadBeforeBodyReleasePoint
		}
		if query.phase == serviceReadClaimRelease {
			point = claimBeforeAuthorityViewPoint
		}
		if err := query.hook(point); err != nil {
			read.err = err
			if query.phase == serviceReadClaimRelease {
				read.err = &storage.Fault{Code: storage.FaultIO, Cause: err}
			}
			return
		}
	}
	if err := read.request.ctx.Err(); err != nil {
		read.err = err
		return
	}
	if !r.runtime.enabled.Load() || read.request.epoch != r.runtime.epoch() {
		read.err = ErrStopped
		return
	}
	if query.phase == serviceReadAuthority {
		var state storage.ReplicaState
		state, read.err = query.state.ReplicaState()
		query.meta, query.queue = state.Meta, state.Queue
		return
	}
	if query.phase == serviceReadCapability {
		observed := query.capability
		observed.State, observed.Fence, observed.Capability, read.err = query.state.ReadServiceCapability(observed.Input.Fence.Token.NodeUID)
		return
	}
	if query.phase == serviceReadRetirementFence {
		observed := read.request.retirementRead
		if observed == nil {
			read.err = ErrNotReady
			return
		}
		var state storage.ReplicaState
		state, read.err = query.state.ReplicaState()
		query.meta, query.queue = state.Meta, state.Queue
		if read.err == nil {
			var fence queue.ServiceFenceRecord
			var found bool
			fence, found, read.err = query.state.ServiceFence(observed.node)
			if found {
				query.retirementFence = &fence
			}
		}
		return
	}
	if query.phase == serviceReadBodyLoad || query.phase == serviceReadInternalBody {
		r.runServiceBodyLoadIO(read)
		return
	}
	if query.phase == serviceReadClaimRelease {
		var state storage.ReplicaState
		state, query.claimCurrent, read.err = query.state.ClaimReleaseState(query.claimResults, query.claimHashes)
		query.meta, query.queue = state.Meta, state.Queue
		if read.err == nil && read.request.authorized {
			read.err = r.observeServiceReadSource(read)
		}
		return
	}
	if query.phase == serviceReadBodyRelease {
		var state storage.ReplicaState
		state, read.err = query.state.ClaimState()
		query.meta, query.queue = state.Meta, state.Queue
		if read.err == nil {
			read.err = r.observeServiceReadSource(read)
		}
		return
	}
	if read.request.query.Kind == dataquery.KindPartitionStatus {
		query.meta, query.queue, query.value, read.err = query.state.ReadCommittedPartitionStatus()
		if errors.Is(read.err, storage.ErrCommittedViewUnavailable) {
			read.err = ErrNotReady
		}
		if read.err == nil && query.hook != nil {
			read.err = query.hook("after_partition_status_query")
		}
	} else {
		query.meta, query.queue, query.value, read.err = query.state.QueryData(read.request.query)
	}
	if read.err == nil && read.request.dataReadAuthorized && read.request.serviceReadExecution != nil && query.hook != nil {
		// 事务已经退出；阻塞此处不持数据库读事务，也不阻塞owner。
		read.err = query.hook(dataReadBeforeServiceReleasePoint)
	}
	if read.err == nil && read.request.serviceReadExecution != nil {
		read.err = r.observeServiceReadSource(read)
	}
}

func (r *Runner) completeServiceReadIO(read *serviceReadIO) {
	r.serviceReadMu.Lock()
	current := r.serviceReads[read.id] == read
	if current {
		delete(r.serviceReads, read.id)
	}
	r.serviceReadMu.Unlock()
	if !current {
		return
	}
	defer r.releaseServiceReadIO(read)
	err := read.err
	if err != nil {
		var fault *storage.Fault
		if errors.As(err, &fault) && (fault.Code == storage.FaultIO || fault.Code == storage.FaultCorrupt) {
			r.fail(err)
		}
	} else if !r.runtime.enabled.Load() || read.request.epoch != r.runtime.epoch() {
		err = ErrStopped
	} else if err = read.request.ctx.Err(); err == nil && !localPartitionStatusRead(read.request) && (read.query == nil || read.query.phase != serviceReadInternalBody) {
		status := r.node.Status()
		if status.RaftState != raft.StateLeader || status.Term != read.term || r.session != read.session {
			err = ErrNotLeader
		}
	}
	if read.admission != nil {
		r.completeClaimAdmissionIO(read, err)
		return
	}
	if query := read.query; query != nil && query.phase == serviceReadClaimRelease {
		pc := query.pending.claim
		if err != nil || r.claimPending[pc.origin] != pc || pc.callerGone {
			r.replyClaimUnknown(pc)
			return
		}
		current := query.claimCurrent && !read.claimChanged
		if read.request.authorized {
			current = current && r.validateServiceReadSource(pc.execution, query.source) == nil
		}
		r.deliverClaimOutcome(pc, query.pending.outcome, query.pending.read, storage.ReplicaState{Meta: query.meta, Queue: query.queue}, current)
		return
	}
	if err != nil {
		replyOwner(read.request, ownerReply{err: err})
		return
	}
	if query := read.query; query != nil {
		if query.phase == serviceReadCapability {
			replyOwner(read.request, r.releaseServiceCapabilityObservation(read))
			return
		}
		if query.phase == serviceReadRetirementFence {
			replyOwner(read.request, r.releaseServiceRetirementFenceObservation(read))
			return
		}
		if query.phase == serviceReadInternalBody {
			if read.body.missing {
				replyOwner(read.request, ownerReply{err: errors.New("任务不存在")})
			} else {
				replyOwner(read.request, ownerReply{body: read.body.data})
				read.body.data = nil
			}
			return
		}
		if query.phase == serviceReadAuthority {
			reply := r.completeServiceAuthorityReadIO(read)
			if !reply.deferred {
				replyOwner(read.request, reply)
			}
			return
		}
		if query.phase == serviceReadBodyLoad {
			if err := r.validateServiceReadSource(*read.request.serviceReadExecution, query.source); err != nil {
				replyOwner(read.request, ownerReply{err: err})
				return
			}
			pending := &pendingDataRead{request: read.request, resource: read.resource}
			reply := r.registerDataRead(pending)
			if reply.deferred {
				pending.body, read.body = read.body, nil
			} else {
				replyOwner(read.request, reply)
			}
			return
		}
		if query.phase == serviceReadBodyRelease {
			reply := r.releaseServiceBodyRead(query.pending, storage.ReplicaState{Meta: query.meta, Queue: query.queue}, query.source)
			if !reply.delivered {
				replyOwner(read.request, reply)
			}
			return
		}
		pending := query.pending
		reply := r.releaseDataReadValue(read.request, read.resource, pending.read, &pending.proof, query.meta, query.queue, query.value, query.source)
		if !reply.delivered {
			replyOwner(read.request, reply)
		}
		return
	}
	replyOwner(read.request, ownerReply{err: auth.ErrAuthorityUnavailable})
}

func (r *Runner) completeServiceAuthorityReadIO(read *serviceReadIO) ownerReply {
	query := read.query
	request := read.request
	resource, err := r.authorizeDataReadView(request, storage.ReplicaState{Meta: query.meta, Queue: query.queue})
	if err != nil {
		return ownerReply{err: err}
	}
	if request.query.Kind == dataquery.KindPartitionStatus {
		r.releaseServiceReadIO(read)
		if localPartitionStatusRead(request) {
			return r.startLocalStatusRead(request, resource)
		}
		return r.registerDataRead(&pendingDataRead{request: request, resource: resource})
	}
	target, err := r.dataServiceTarget(resource.LifecycleEpoch, r.dataTarget.PlacementEpoch)
	if err != nil {
		return ownerReply{err: err}
	}
	execution, err := r.options.AuthGate.DataExecution(request.session, target)
	if err != nil {
		return ownerReply{err: err}
	}
	request.serviceReadExecution = &execution
	pending := &pendingDataRead{request: request, resource: resource, proof: DataReadProof{RequestID: read.id, ObservedTerm: read.term, LeaderSession: read.session, RuntimeEpoch: request.epoch}}
	// 前段已真实退出；先归还其额度，避免阶段切换临时需要两个节点IO槽。
	r.releaseServiceReadIO(read)
	if request.kind == requestReadBodyAuthorized {
		return r.startServiceQueryReadTask(pending, serviceReadBodyLoad)
	}
	return r.registerDataRead(pending)
}

func (r *Runner) closeServiceReads() {
	r.serviceReadWorkers.Wait()
	for r.serviceReadsBusy() {
		r.completeServiceReadIO(<-r.serviceReadDone)
	}
}

func (r *Runner) checkServiceReadIOWatchdog() {
	now := r.runtime.clock.Now()
	stalled := false
	r.serviceReadMu.Lock()
	for _, read := range r.serviceReads {
		started := read.started.Load()
		if started != 0 && now >= time.Duration(started-1) && now-time.Duration(started-1) >= r.runtime.stallLimit && read.started.CompareAndSwap(started, 0) {
			stalled = true
		}
	}
	r.serviceReadMu.Unlock()
	if stalled {
		r.runtime.disable(storage.FaultIO)
		r.notifyDataReadOwner()
		r.signalClaimWake()
	}
}

func (r *Runner) serviceReadExecutionCurrent(execution queue.ServiceExecution) error {
	current, err := r.state.ServiceExecutionCurrent(execution)
	if err != nil {
		var fault *storage.Fault
		if errors.As(err, &fault) && (fault.Code == storage.FaultCorrupt || fault.Code == storage.FaultIO) {
			r.fail(err)
		}
		return err
	}
	if !current {
		return auth.ErrAuthorityUnavailable
	}
	return nil
}

// 受信内部本地读取保留follower/恢复语义，公开授权入口仍走独立权限与fresh quorum链路。
func (r *Runner) beginInternalBodyRead(request ownerRequest) ownerReply {
	if err := request.entryID.Validate(); err != nil {
		return ownerReply{err: err}
	}
	if request.entryID.PartitionUID != r.identity.Scope.PartitionUID {
		return ownerReply{err: dataquery.ErrInvalidQuery}
	}
	id, err := randomNonzeroReadID()
	if err != nil {
		return ownerReply{err: err}
	}
	pending := &pendingDataRead{request: request, proof: DataReadProof{RequestID: id, RuntimeEpoch: request.epoch}}
	return r.startServiceQueryReadTask(pending, serviceReadInternalBody)
}

// beginServiceBodyRead只在owner规范请求和检查凭据，资源与正文均由有界工作读取。
func (r *Runner) beginServiceBodyRead(request ownerRequest) ownerReply {
	if request.ctx == nil || request.entryID.PartitionUID != r.identity.Scope.PartitionUID || request.serviceReadExecution != nil {
		return ownerReply{err: auth.ErrPermissionDenied}
	}
	request.query = dataquery.Query{Kind: dataquery.KindTask, Consistency: dataquery.ConsistencyLinearizable, EntryID: request.entryID}
	request.dataReadAuthorized = true
	return r.startServiceAuthorityReadIO(request)
}

func (r *Runner) releaseServiceBodyRead(pending *pendingDataRead, state storage.ReplicaState, source *serviceReadSourceObservation) ownerReply {
	request := pending.request
	if err := r.validateServiceReadSource(*request.serviceReadExecution, source); err != nil {
		return ownerReply{err: err}
	}
	var err error
	err = r.runtime.run(request.epoch, func() error {
		return r.options.AuthGate.ReleaseDataExecution(request.session, pending.resource, *request.serviceReadExecution, func() error {
			if err := request.ctx.Err(); err != nil {
				return err
			}
			status := r.node.Status()
			if pending.read == 0 || state.Meta.AppliedIndex < pending.read || status.Commit < pending.read || status.RaftState != raft.StateLeader || status.Term != pending.proof.ObservedTerm || status.Term != r.leaderTerm || r.session != pending.proof.LeaderSession {
				return ErrNotLeader
			}
			q := state.Queue
			resource := pending.resource
			if q.QueueUID != r.identity.Scope.QueueUID || q.PartitionUID != resource.PartitionUID || q.OwnerGroupUID != resource.OwnerGroupUID || uint64(q.Fence.Epoch) != resource.LifecycleEpoch {
				return auth.ErrPermissionDenied
			}
			if pending.body.missing {
				return errors.New("任务不存在")
			}
			replyOwner(request, ownerReply{body: pending.body.data})
			// 成功时字节所有权移交回复；清理不得再擦除已发送正文。
			pending.body.data = nil
			return nil
		})
	})
	return ownerReply{err: err, delivered: err == nil}
}
