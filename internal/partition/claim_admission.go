package partition

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"errors"
	"math"

	"github.com/dong123444/RivetMQ/internal/apicontract"
	"github.com/dong123444/RivetMQ/internal/auth"
	"github.com/dong123444/RivetMQ/internal/dataquery"
	"github.com/dong123444/RivetMQ/internal/logcodec"
	"github.com/dong123444/RivetMQ/internal/queue"
	"github.com/dong123444/RivetMQ/internal/storage"
	"go.etcd.io/raft/v3"
)

type claimReadPhase uint8

const (
	claimReadAuthority claimReadPhase = iota
	claimReadCandidates
	claimReadBodies
)

// 一个等待者始终只有一个原生工作；在owner和工作线程间按完成事件转移所有权。
type claimPreparation struct {
	state       storage.ReplicaState
	candidates  []storage.ClaimCandidate
	items       []queue.ClaimBatchItem
	deliveries  []claimDeliveryData
	charge      uint64
	bodiesReady bool
	hadReserved bool
	execution   queue.ServiceExecution
	bodyFailure StorageFailure
}

type claimAdmissionIO struct {
	waiter   *claimWaiter // 仅owner使用，工作线程不解引用
	prepared *claimPreparation
	state    *storage.StateStore
	hook     storage.Hook
	phase    claimReadPhase
	limit    int
	reserved map[queue.EntryID]struct{}
}

func (r *Runner) releaseClaimPreparation(prepared *claimPreparation) {
	if prepared == nil {
		return
	}
	clearClaimDeliveryData(prepared.deliveries)
	prepared.deliveries, prepared.items, prepared.candidates = nil, nil, nil
	r.options.ClaimBudget.releaseBytes(prepared.charge)
	prepared.charge = 0
}

func (r *Runner) startClaimAdmissionIO(w *claimWaiter, phase claimReadPhase, prepared *claimPreparation, limit int) error {
	if w.io != nil {
		return ErrNotReady
	}
	if err := r.claimWaiterState(w); err != nil {
		return err
	}
	if !r.options.ClaimBudget.acquireReader() {
		return ErrClaimReaderBudget
	}
	newPreparation := prepared == nil
	if newPreparation {
		if ok, active := r.options.ClaimBudget.acquireBytesInfo(serviceQueryReadBytes); !ok {
			r.options.ClaimBudget.releaseReader()
			reject := &ClaimBytesReject{ActiveBytes: active, RequestBytes: serviceQueryReadBytes}
			if phase == claimReadAuthority {
				reject.err = ErrClaimAuthorityBytes
			} else {
				reject.err = ErrClaimCandidateBytes
			}
			return reject
		}
		prepared = &claimPreparation{charge: serviceQueryReadBytes}
	}
	id, err := randomNonzeroReadID()
	var operation *storage.DirectoryOperation
	if err == nil {
		operation, err = r.directory.AcquireOperation()
	}
	if err != nil {
		if newPreparation {
			r.releaseClaimPreparation(prepared)
		}
		r.options.ClaimBudget.releaseReader()
		return err
	}
	admission := &claimAdmissionIO{waiter: w, prepared: prepared, state: r.state, hook: r.options.Hook, phase: phase, limit: limit}
	if phase == claimReadCandidates {
		prepared.hadReserved = len(r.claimReservations) != 0
		admission.reserved = make(map[queue.EntryID]struct{}, len(r.claimReservations))
		for id := range r.claimReservations {
			admission.reserved[id] = struct{}{}
		}
	}
	status := r.node.Status()
	read := &serviceReadIO{id: id, request: w.request, store: r.body, catalog: r.catalog, operation: operation, term: status.Term, session: r.session, admission: admission}
	w.io, w.prepared = read, nil
	r.launchServiceReadIO(read)
	return nil
}

func (r *Runner) runClaimAdmissionIO(read *serviceReadIO) {
	admission := read.admission
	prepared := admission.prepared
	point := claimBeforeAuthorityViewPoint
	if admission.phase == claimReadCandidates {
		point = claimBeforeCandidatesPoint
	}
	if admission.phase == claimReadBodies {
		point = claimBeforeBodyReadPoint
		segments := make([][16]byte, 0, len(prepared.candidates))
		for _, candidate := range prepared.candidates {
			segments = append(segments, candidate.BodyRef.SegmentID)
		}
		var err error
		read.pin, err = read.catalog.Protect(storage.BodyPinReader, segments)
		if err != nil {
			if errors.Is(err, storage.ErrBodyCatalogUnavailable) {
				read.err = ErrNotReady
			} else if errors.Is(err, storage.ErrBodyCatalogLimit) {
				read.err = ErrClaimOverloaded
			} else {
				read.err = &storage.Fault{Code: storage.FaultIO, Cause: err}
			}
			return
		}
	}
	if admission.hook != nil {
		if err := admission.hook(point); err != nil {
			read.err = &storage.Fault{Code: storage.FaultIO, Cause: err}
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
	switch admission.phase {
	case claimReadAuthority:
		prepared.state, read.err = admission.state.ClaimState()
	case claimReadCandidates:
		prepared.state.Meta, prepared.state.Queue, prepared.candidates, read.err = admission.state.ClaimCandidates(admission.limit, admission.reserved)
		if read.err == nil && admission.hook != nil {
			if err := admission.hook("after_claim_candidates"); err != nil {
				read.err = &storage.Fault{Code: storage.FaultIO, Cause: err}
			}
		}
	case claimReadBodies:
		prepared.items = make([]queue.ClaimBatchItem, len(prepared.candidates))
		prepared.deliveries = make([]claimDeliveryData, len(prepared.candidates))
		for i, candidate := range prepared.candidates {
			if err := read.request.ctx.Err(); err != nil {
				read.err = err
				return
			}
			body, err := read.store.Read(candidate.BodyRef)
			if err != nil {
				clear(body)
				prepared.bodyFailure = bodyReadFailure(err)
				read.err = &storage.Fault{Code: storage.FaultIO, Cause: err}
				return
			}
			if uint64(len(body)) != candidate.BodyRef.Length || uint64(len(body)) != candidate.Task.Body.SizeBytes {
				clear(body)
				prepared.bodyFailure = FailureBodyCorrupt
				read.err = &storage.Fault{Code: storage.FaultCorrupt, Cause: errors.New("Claim候选正文长度不匹配")}
				return
			}
			raw := make([]byte, 32)
			if _, err := rand.Read(raw); err != nil {
				clear(raw)
				clear(body)
				read.err = err
				return
			}
			prepared.items[i] = queue.ClaimBatchItem{EntryID: candidate.Task.ID, Generation: candidate.Task.Generation, Input: queue.ClaimInput{ExpectedReadySequence: candidate.Task.ReadySequence, TokenHash: queue.TokenHash(sha256.Sum256(raw)), LeaseDuration: candidate.Task.Policy.LeaseDuration}}
			prepared.deliveries[i] = claimDeliveryData{rawToken: raw, envelope: queue.MessageEnvelope{Metadata: candidate.Task.Metadata.Clone(), Body: body}}
		}
		prepared.bodiesReady = true
	default:
		read.err = ErrNotAdmitted
	}
}

func (r *Runner) completeClaimAdmissionIO(read *serviceReadIO, err error) {
	admission := read.admission
	w := admission.waiter
	if w.io != read || w.finished {
		return
	}
	w.io = nil
	index := -1
	for i, waiter := range r.claimWaiters {
		if waiter == w {
			index = i
			break
		}
	}
	if index < 0 {
		return
	}
	if err == nil {
		err = r.claimWaiterState(w)
	}
	if err == nil && (read.claimChanged || !r.serviceReadStampCurrent(read.stamp)) {
		err = ErrNotReady
	}
	if err != nil {
		if failure := admission.prepared.bodyFailure; failure != "" {
			r.emitStorageFailure(Event{Kind: "STORAGE_FAILURE", Failure: failure, Result: ObserveFailed})
		}
		var budget dataquery.BudgetError
		if errors.As(err, &budget) {
			if admission.phase == claimReadAuthority {
				err = auth.ErrAuthorityUnavailable
			} else {
				err = ErrClaimOverloaded
			}
		}
		if errors.Is(err, storage.ErrClaimBodyReference) {
			r.emitStorageFailure(Event{Kind: "STORAGE_FAILURE", Failure: FailureBodyReference, Result: ObserveFailed})
		}
		r.finishClaimWaiter(index, ownerReply{err: err})
		r.releaseServiceReadIO(read)
	} else if admission.phase == claimReadAuthority {
		state := admission.prepared.state
		r.releaseServiceReadIO(read)
		if err := r.installClaimAuthorityView(w, state); err != nil {
			r.finishClaimWaiter(index, ownerReply{err: err})
		}
	} else {
		w.prepared = admission.prepared
		read.admission = nil
		r.releaseServiceReadIO(read)
	}
	if r.runtime.enabled.Load() {
		r.processClaimWaiters()
	} else {
		r.processClaimWake()
	}
}

func (r *Runner) tryClaimWaiter(w *claimWaiter) (apicontract.ClaimOutcome, bool, bool, error) {
	prepared := w.prepared
	defer func() {
		if w.prepared == prepared {
			r.releaseClaimPreparation(prepared)
			w.prepared = nil
		}
	}()
	if err := r.claimWaiterState(w); err != nil {
		return apicontract.ClaimOutcome{}, false, false, err
	}
	status := r.node.Status()
	if status.RaftState != raft.StateLeader || status.Term != r.leaderTerm || !r.timerReady || status.Term == 0 {
		return apicontract.ClaimOutcome{}, false, false, ErrNotLeader
	}
	leaderSession := r.session
	if leaderSession == 0 {
		return apicontract.ClaimOutcome{}, false, false, ErrNotLeader
	}
	termAtCommit, termErr := r.memory.Term(status.Commit)
	if termErr != nil || termAtCommit != status.Term {
		if w.request.claimRequest.WaitTimeout() == 0 {
			return apicontract.ClaimOutcome{}, false, false, ErrNotReady
		}
		return apicontract.ClaimOutcome{}, false, true, nil
	}
	if prepared == nil && status.Term == w.emptyAtTerm && status.Commit == w.emptyAtIndex && r.runtime.progress.Load().index == status.Commit {
		// 同一任期与应用位点的空队列仍有效，等待新提交或本次请求到期。
		return apicontract.ClaimOutcome{}, false, true, nil
	}
	last, err := r.memory.LastIndex()
	if err != nil || last == math.MaxUint64 {
		if err == nil {
			err = errors.New("Raft LastIndex 溢出")
		}
		return apicontract.ClaimOutcome{}, false, false, err
	}
	index := last + 1
	availableSlots := uint64(maxTimerEntries) - min(uint64(maxTimerEntries), r.timers.leaseCount()+r.reserved)
	if availableSlots == 0 || r.options.AdmissionLimits == nil && (len(r.pending) >= 256 || r.batchPendingBytes >= maxPendingBatchFrameBytes) {
		return apicontract.ClaimOutcome{}, false, false, ErrClaimOverloaded
	}
	limit := int(w.request.claimRequest.MaxMessages())
	if uint64(limit) > availableSlots {
		limit = int(availableSlots)
	}
	if prepared == nil && r.runtime.progress.Load().index == status.Commit {
		meta, queueState, value, err := r.state.ReadCommittedPartitionStatus()
		if err == nil && meta.AppliedIndex == status.Commit && value.PartitionCounts.Available == 0 {
			// 空计数、队列状态和应用位点来自同一次提交；继续执行原有的生命周期与权限检查。
			prepared = &claimPreparation{state: storage.ReplicaState{Meta: meta, Queue: queueState}}
		}
	}
	if prepared == nil {
		err := r.startClaimAdmissionIO(w, claimReadCandidates, nil, limit)
		return apicontract.ClaimOutcome{}, false, true, err
	}
	stateMeta, queueState, candidates := prepared.state.Meta, prepared.state.Queue, prepared.candidates
	if len(candidates) > limit {
		candidates = candidates[:limit]
	}
	currentLifecycleEpoch := uint64(queueState.Fence.Epoch)
	if w.lifecycleEpoch == 0 {
		// 首次观察到有界且真实的队列状态后固定本次等待的生命周期。
		w.lifecycleEpoch = currentLifecycleEpoch
	} else if currentLifecycleEpoch != w.lifecycleEpoch {
		return apicontract.ClaimOutcome{}, false, false, auth.ErrPermissionDenied
	}
	if !prepared.bodiesReady && stateMeta.GenesisPosition.Index != 0 && stateMeta.AppliedIndex != status.Commit && r.runtime.progress.Load().index == status.Commit {
		// 仅刷新尚未提议的只读候选，补偿查询期间被消费的ready通知；不重放写入。
		r.releaseClaimPreparation(prepared)
		w.prepared = nil
		err := r.startClaimAdmissionIO(w, claimReadCandidates, nil, limit)
		return apicontract.ClaimOutcome{}, false, true, err
	}
	if stateMeta.GenesisPosition.Index == 0 || (!prepared.bodiesReady && stateMeta.AppliedIndex != status.Commit) || r.runtime.progress.Load().index != status.Commit {
		if w.request.claimRequest.WaitTimeout() == 0 {
			return apicontract.ClaimOutcome{}, false, false, ErrNotReady
		}
		return apicontract.ClaimOutcome{}, false, true, nil
	}
	if queueState.QueueUID != r.identity.Scope.QueueUID || queueState.PartitionUID != r.identity.Scope.PartitionUID || queueState.OwnerGroupUID != r.identity.Scope.OwnerGroupUID {
		return apicontract.ClaimOutcome{}, false, false, ErrNotReady
	}
	if queueState.OwnerState != queue.OwnerActive || queueState.Fence.Mode == queue.ModePausedClaim || queueState.Fence.Mode == queue.ModePausedAll || queueState.Fence.Mode == queue.ModeCreating || queueState.Fence.Mode == queue.ModeDeleted {
		return apicontract.ClaimOutcome{}, false, false, ErrNotReady
	}
	if w.request.authorized && (uint64(queueState.Fence.Epoch) != w.resource.LifecycleEpoch || w.resource.Operation != queue.CmdClaim) {
		return apicontract.ClaimOutcome{}, false, false, auth.ErrPermissionDenied
	}
	if len(candidates) == 0 {
		if w.request.claimRequest.WaitTimeout() == 0 {
			return apicontract.ClaimOutcome{Empty: true}, false, false, nil
		}
		// 读取时若跳过了在途保留项，保留释放后可能在同一位点变得可领。
		if !prepared.hadReserved {
			w.emptyAtTerm, w.emptyAtIndex = status.Term, stateMeta.AppliedIndex
		}
		return apicontract.ClaimOutcome{}, false, true, nil
	}
	shapes := make([]apicontract.ClaimItemShape, 0, len(candidates))
	prefix := 0
	var responseBytes uint32
	for i, candidate := range candidates {
		if candidate.Task.DeliveryCount == math.MaxUint32 {
			break
		}
		shape := apicontract.ClaimItemShape{EntryID: candidate.Task.ID, Metadata: candidate.Task.Metadata, BodyBytes: candidate.BodyRef.Length, Generation: candidate.Task.Generation, DeliveryCount: candidate.Task.DeliveryCount + 1, LeaseDuration: candidate.Task.Policy.LeaseDuration}
		trial := append(shapes, shape)
		size, sizeErr := apicontract.ClaimSuccessSize(w.target, index, trial)
		if sizeErr != nil {
			return apicontract.ClaimOutcome{}, false, false, sizeErr
		}
		if size > w.request.claimRequest.MaxResponseBytes() {
			if i == 0 {
				if prepared.bodiesReady {
					return apicontract.ClaimOutcome{}, false, false, ErrNotReady
				}
				return apicontract.ClaimOutcome{RequiredBytes: size}, false, false, nil
			}
			break
		}
		shapes = trial
		prefix++
		responseBytes = size
	}
	if prefix == 0 {
		return apicontract.ClaimOutcome{}, false, false, ErrNotReady
	}
	if !prepared.bodiesReady {
		if w.request.authorized {
			target, targetErr := r.dataServiceTarget(uint64(queueState.Fence.Epoch), w.target.PlacementEpoch)
			if targetErr != nil {
				return apicontract.ClaimOutcome{}, false, false, targetErr
			}
			prepared.execution, err = r.options.AuthGate.DataExecution(w.request.session, target)
			if err != nil {
				return apicontract.ClaimOutcome{}, false, false, err
			}
		}
		// 正文读取期间，Raft 下标可让响应多占至多 9 个 varint 字节和 1 个外层长度字节。
		const maxIndexGrowthBytes = 10
		bodyCharge := min(uint64(w.request.claimRequest.MaxResponseBytes()), uint64(responseBytes)+maxIndexGrowthBytes) * 3
		if ok, active := r.options.ClaimBudget.acquireBytesInfo(bodyCharge); !ok {
			return apicontract.ClaimOutcome{}, false, false, &ClaimBytesReject{err: ErrClaimBodyBytes, ActiveBytes: active, RequestBytes: bodyCharge}
		}
		prepared.charge += bodyCharge
		prepared.candidates = candidates[:prefix]
		err := r.startClaimAdmissionIO(w, claimReadBodies, prepared, 0)
		return apicontract.ClaimOutcome{}, false, true, err
	}
	items, deliveries := prepared.items[:prefix], prepared.deliveries[:prefix]
	clearClaimDeliveryData(prepared.deliveries[prefix:])
	if responseBytes == 0 || uint64(responseBytes) > maxActiveClaimBytes {
		clearClaimDeliveryData(deliveries)
		return apicontract.ClaimOutcome{}, false, false, ErrClaimOverloaded
	}
	sequence := r.sequence.Add(1)
	if sequence == 0 {
		clearClaimDeliveryData(deliveries)
		return apicontract.ClaimOutcome{}, false, false, ErrStopped
	}
	origin := logcodec.Origin{ReplicaID: r.identity.ReplicaID, RunID: r.directory.RunID(), Sequence: sequence}
	command := queue.ClaimBatchCommand{QueueUID: r.identity.Scope.QueueUID, PartitionUID: r.identity.Scope.PartitionUID, LifecycleEpoch: uint64(queueState.Fence.Epoch), Items: items}
	frame := logcodec.Frame{Kind: logcodec.KindClaimBatch, Scope: r.identity.Scope, Origin: origin, Claim: &command}
	var expectedExecution queue.ServiceExecution
	if w.request.authorized {
		expectedExecution = prepared.execution
		frame.ExecutionSource = &queue.DataExecutionSource{Service: &expectedExecution}
	}
	data, err := logcodec.Encode(frame)
	if err != nil {
		clearClaimDeliveryData(deliveries)
		return apicontract.ClaimOutcome{}, false, false, errors.Join(ErrNotAdmitted, err)
	}
	frameBytes := uint64(len(data))
	usedSlots := r.timers.leaseCount() + min(r.reserved, uint64(maxTimerEntries))
	if frameBytes > maxPendingBatchFrameBytes || usedSlots > maxTimerEntries || uint64(prefix) > maxTimerEntries-usedSlots {
		clearClaimDeliveryData(deliveries)
		return apicontract.ClaimOutcome{}, false, true, nil
	}
	if r.options.AdmissionLimits == nil {
		if len(r.pending) >= 256 || frameBytes > maxPendingBatchFrameBytes-r.batchPendingBytes {
			clearClaimDeliveryData(deliveries)
			return apicontract.ClaimOutcome{}, false, true, nil
		}
	} else if reason := r.publicAdmissionReason(AdmissionP2, frameBytes, false); reason != AdmissionRejectNone {
		r.noteAdmissionReject(reason)
		clearClaimDeliveryData(deliveries)
		return apicontract.ClaimOutcome{}, false, false, ErrClaimOverloaded
	}
	var creationAdmission CreationAdmission
	if r.options.CreationGate != nil {
		creationAdmission = CreationAdmission{Scope: r.identity.Scope, RunID: r.directory.RunID(), LifecycleEpoch: uint64(queueState.Fence.Epoch), RuntimeEpoch: w.epoch}
	}
	var authAdmission auth.Admission
	if w.request.authorized {
		permissions, permissionErr := auth.PermissionsForQueueCommand(queue.CmdClaim)
		if permissionErr != nil {
			clearClaimDeliveryData(deliveries)
			return apicontract.ClaimOutcome{}, false, false, permissionErr
		}
		authAdmission = auth.Admission{Scope: auth.ScopeData, QueueUID: queueState.QueueUID, PartitionUID: queueState.PartitionUID, OwnerGroupUID: queueState.OwnerGroupUID, LifecycleEpoch: uint64(queueState.Fence.Epoch), Operation: queue.CmdClaim, Permissions: permissions}
	}
	appendProposal := func() error {
		if err := w.request.ctx.Err(); err != nil {
			return errors.Join(ErrNotAdmitted, err)
		}
		currentStatus := r.node.Status()
		if w.epoch != r.runtime.epoch() || !r.runtime.enabled.Load() || currentStatus.RaftState != raft.StateLeader || currentStatus.Term != status.Term || currentStatus.Commit != status.Commit || currentStatus.Term != r.leaderTerm || r.session != leaderSession || r.runtime.progress.Load().index != currentStatus.Commit || uint64(queueState.Fence.Epoch) != command.LifecycleEpoch {
			return ErrStopped
		}
		currentLast, currentErr := r.memory.LastIndex()
		if currentErr != nil || currentLast == math.MaxUint64 || currentLast+1 != index {
			if currentErr != nil {
				return currentErr
			}
			return ErrNotReady
		}
		if err := r.node.Propose(data); err != nil {
			return errors.Join(ErrNotAdmitted, err)
		}
		r.startObservedOperation(origin, w.request.ctx, ObserveClaim)
		pending := pendingProposal{batchDone: nil, ctx: w.request.ctx, claimCount: uint64(prefix), batchFrameBytes: frameBytes, admissionClass: AdmissionP2, frameBytes: frameBytes}
		r.pending[origin] = pending
		r.admissionRejectReason = AdmissionRejectNone
		r.batchPendingBytes += frameBytes
		r.reserved += uint64(prefix)
		entryIDs := make([]queue.EntryID, len(command.Items))
		for i := range command.Items {
			entryIDs[i] = command.Items[i].EntryID
		}
		pc := &pendingClaim{origin: origin, request: w.request, target: w.target, term: status.Term, session: leaderSession, epoch: w.epoch, lifecycleEpoch: command.LifecycleEpoch, deliveries: deliveries, entryIDs: entryIDs, itemCount: len(command.Items), activeBytes: prepared.charge, applyIndex: index}
		pc.execution = expectedExecution
		r.claimPending[origin] = pc
		for _, item := range command.Items {
			r.claimReservations[item.EntryID] = origin
		}
		prepared.charge, prepared.deliveries = 0, nil
		pending.stopCancel = context.AfterFunc(w.request.ctx, r.signalClaimWake)
		r.pending[origin] = pending
		return nil
	}
	finalAppend := appendProposal
	if r.options.CreationGate != nil {
		old := finalAppend
		finalAppend = func() error { return r.options.CreationGate.Admit(creationAdmission, old) }
	}
	if w.request.authorized {
		finalAppendOld := finalAppend
		finalAppend = func() error {
			return r.options.AuthGate.AdmitDataExecution(w.request.session, authAdmission, expectedExecution, finalAppendOld)
		}
	}
	err = r.runtime.run(w.epoch, finalAppend)
	if err != nil {
		clearClaimDeliveryData(deliveries)
		return apicontract.ClaimOutcome{}, false, false, err
	}
	return apicontract.ClaimOutcome{}, true, false, nil
}

func clearClaimDeliveryData(items []claimDeliveryData) {
	for i := range items {
		clear(items[i].rawToken)
		clear(items[i].envelope.Body)
		items[i] = claimDeliveryData{}
	}
}
