package partition

import (
	"context"
	"errors"
	"fmt"

	"github.com/dong123444/RivetMQ/internal/queue"
	"github.com/dong123444/RivetMQ/internal/storage"
	"go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"
)

var ErrSnapshotTransferUnsupported = errors.New("分区快照传输入口不可用")
var ErrSnapshotWorkerLimit = errors.New("快照I/O并发预算不足")

const snapshotWorkerMaxInFlight = 16

func (r *Runner) beginSnapshotWorker() bool {
	if r == nil {
		return false
	}
	r.snapshotWorkerMu.Lock()
	defer r.snapshotWorkerMu.Unlock()
	limit := snapshotWorkerMaxInFlight
	if r.options.AdmissionLimits != nil {
		limit = int(maxNodeSnapshotWorkers)
	}
	if r.snapshotClosing || r.snapshotWorkerCount >= limit {
		return false
	}
	if r.options.AdmissionLimits != nil && (r.options.SnapshotBudget == nil || !r.options.SnapshotBudget.TryAcquire()) {
		return false
	}
	r.snapshotWorkerCount++
	r.snapshotWorkers.Add(1)
	return true
}

func (r *Runner) endSnapshotWorker() {
	r.snapshotWorkerMu.Lock()
	if r.snapshotWorkerCount == 0 {
		r.snapshotWorkerMu.Unlock()
		return
	}
	r.snapshotWorkerCount--
	r.snapshotWorkerMu.Unlock()
	if r.options.AdmissionLimits != nil && r.options.SnapshotBudget != nil {
		r.options.SnapshotBudget.Release()
	}
	r.snapshotWorkers.Done()
}

func (r *Runner) pinSnapshotGeneration(generation [16]byte) bool {
	r.snapshotRootsMu.Lock()
	defer r.snapshotRootsMu.Unlock()
	if r.snapshotGenerationPins[generation] == snapshotRetirementReserved {
		return false
	}
	r.snapshotGenerationPins[generation]++
	return true
}

func (r *Runner) unpinSnapshotGeneration(generation [16]byte) {
	r.snapshotRootsMu.Lock()
	if count := r.snapshotGenerationPins[generation]; count > 1 {
		r.snapshotGenerationPins[generation] = count - 1
	} else if count == 1 {
		delete(r.snapshotGenerationPins, generation)
	}
	r.snapshotRootsMu.Unlock()
}

// SnapshotSource提供经过完整复验的generation，并向指定目标仓库复制真实文件。
type SnapshotSource interface {
	SnapshotManifest(context.Context, uint64) (storage.SnapshotManifest, error)
	CopyTo(context.Context, storage.SnapshotManifest, *storage.SnapshotRepository) error
}

// SnapshotTransport传递完整Raft控制消息；大正文由CopyTo/repository复制。
type SnapshotTransport interface {
	TransferSnapshot(context.Context, storage.Identity, [16]byte, uint64, raftpb.Message, storage.SnapshotManifest, SnapshotSource) error
}

func (r *Runner) SnapshotManifest(ctx context.Context, index uint64) (result storage.SnapshotManifest, retErr error) {
	if r == nil || ctx == nil || index == 0 {
		return storage.SnapshotManifest{}, ErrSnapshotTransferUnsupported
	}
	if !r.beginSnapshotWorker() {
		return storage.SnapshotManifest{}, ErrStopped
	}
	defer r.endSnapshotWorker()
	workCtx, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(r.snapshotOpsContext, cancel)
	defer func() { stop(); cancel() }()
	epoch := r.runtime.epoch()
	if err := r.runtime.snapshotBegin(epoch); err != nil {
		return storage.SnapshotManifest{}, err
	}
	defer r.runtime.snapshotDone(epoch)
	workCtx = storage.WithSnapshotProgress(workCtx, func(string) error { return r.runtime.snapshotProgress(epoch) })
	operation, err := r.directory.AcquireOperation()
	if err != nil {
		return storage.SnapshotManifest{}, err
	}
	operationFinished := false
	r.bodyStoreMu.RLock()
	catalog := r.catalog
	r.bodyStoreMu.RUnlock()
	defer func() {
		if !operationFinished {
			closeErr := operation.Close()
			retErr = errors.Join(retErr, closeErr)
			if snapshotOperationUnknown(closeErr) {
				retErr = errors.Join(retErr, operation.Freeze(closeErr))
				_ = catalog.BlockGC()
				r.fail(&storage.Fault{Code: storage.FaultIO, Cause: retErr})
			}
		}
	}()
	repo, err := storage.OpenSnapshotRepository(r.directory, storage.DefaultSnapshotRepositoryLimits())
	if err != nil {
		return storage.SnapshotManifest{}, err
	}
	candidates, err := repo.Candidates(workCtx)
	if err != nil {
		return storage.SnapshotManifest{}, err
	}
	var found *storage.SnapshotManifest
	for _, candidate := range candidates {
		manifest, decodeErr := storage.DecodeSnapshotManifest(candidate.Manifest)
		if decodeErr != nil || manifest.Index != index {
			continue
		}
		if !r.pinSnapshotGeneration(manifest.Generation) {
			return storage.SnapshotManifest{}, storage.ErrBodyCatalogHeld
		}
		generation, readErr := repo.ReadGeneration(workCtx, manifest)
		if readErr != nil {
			if snapshotOperationUnknown(readErr) {
				operationFinished = true
				_ = operation.Freeze(readErr)
				_ = catalog.BlockGC()
				r.fail(&storage.Fault{Code: storage.FaultIO, Cause: readErr})
				return storage.SnapshotManifest{}, readErr
			}
			r.unpinSnapshotGeneration(manifest.Generation)
			return storage.SnapshotManifest{}, readErr
		}
		r.unpinSnapshotGeneration(manifest.Generation)
		if found != nil && !snapshotManifestEqual(*found, generation.Manifest) {
			return storage.SnapshotManifest{}, errors.Join(storage.ErrSnapshotConflict, errors.New("同位置存在冲突快照"))
		}
		copy := generation.Manifest
		found = &copy
	}
	if found == nil {
		return storage.SnapshotManifest{}, storage.ErrSnapshotMissing
	}
	if err = operation.Close(); err != nil {
		operationFinished = true
		_ = operation.Freeze(err)
		_ = catalog.BlockGC()
		r.fail(&storage.Fault{Code: storage.FaultIO, Cause: err})
		return storage.SnapshotManifest{}, err
	}
	operationFinished = true
	return *found, nil
}

func snapshotManifestEqual(a, b storage.SnapshotManifest) bool {
	if a.Scope != b.Scope || a.Generation != b.Generation || a.Index != b.Index || a.Term != b.Term || a.State != b.State || len(a.Bodies) != len(b.Bodies) || a.ConfState.Equivalent(b.ConfState) != nil {
		return false
	}
	for i := range a.Bodies {
		if a.Bodies[i] != b.Bodies[i] {
			return false
		}
	}
	return true
}

// CopyTo持有来源目录lease和transfer pin直至目标完成真实复制。
func (r *Runner) CopyTo(ctx context.Context, manifest storage.SnapshotManifest, target *storage.SnapshotRepository) error {
	if r == nil || ctx == nil || target == nil {
		return ErrSnapshotTransferUnsupported
	}
	if !r.beginSnapshotWorker() {
		return ErrStopped
	}
	defer r.endSnapshotWorker()
	copyCtx, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(r.snapshotOpsContext, cancel)
	defer func() { stop(); cancel() }()
	epoch := r.runtime.epoch()
	if err := r.runtime.snapshotBegin(epoch); err != nil {
		return err
	}
	defer r.runtime.snapshotDone(epoch)
	copyCtx = storage.WithSnapshotProgress(copyCtx, func(string) error { return r.runtime.snapshotProgress(epoch) })
	r.bodyStoreMu.RLock()
	defer r.bodyStoreMu.RUnlock()
	catalog := r.catalog
	operation, err := r.directory.AcquireOperation()
	if err != nil {
		return err
	}
	repo, err := storage.OpenSnapshotRepository(r.directory, storage.DefaultSnapshotRepositoryLimits())
	if err != nil {
		return errors.Join(err, operation.Close())
	}
	if !r.pinSnapshotGeneration(manifest.Generation) {
		return errors.Join(storage.ErrBodyCatalogHeld, operation.Close())
	}
	preserveGenerationPin := false
	defer func() {
		if !preserveGenerationPin {
			r.unpinSnapshotGeneration(manifest.Generation)
		}
	}()
	generation, err := repo.ReadGeneration(copyCtx, manifest)
	if err != nil {
		if snapshotOperationUnknown(err) {
			preserveGenerationPin = true
			_ = catalog.BlockGC()
			_ = operation.Freeze(err)
			r.fail(&storage.Fault{Code: storage.FaultIO, Cause: err})
			return err
		}
		return errors.Join(err, operation.Close())
	}
	pin, err := catalog.Protect(storage.BodyPinTransfer, snapshotRootIDs(generation.Manifest))
	if err != nil {
		return errors.Join(err, operation.Close())
	}
	if _, err = target.Receive(copyCtx, repo, generation.Manifest); err != nil {
		if snapshotOperationUnknown(err) {
			preserveGenerationPin = true
			_ = catalog.Freeze(pin)
			_ = catalog.BlockGC()
			_ = operation.Freeze(err)
			r.fail(&storage.Fault{Code: storage.FaultIO, Cause: err})
			return err
		}
		cleanupErr := errors.Join(catalog.Release(pin), operation.Close())
		if snapshotOperationUnknown(cleanupErr) {
			preserveGenerationPin = true
			_ = catalog.Freeze(pin)
			_ = catalog.BlockGC()
			_ = operation.Freeze(cleanupErr)
			r.fail(&storage.Fault{Code: storage.FaultIO, Cause: cleanupErr})
		}
		return errors.Join(err, cleanupErr)
	}
	if err = catalog.Release(pin); err != nil {
		preserveGenerationPin = true
		_ = catalog.Freeze(pin)
		_ = catalog.BlockGC()
		_ = operation.Freeze(err)
		r.fail(&storage.Fault{Code: storage.FaultApply, Cause: err})
		return err
	}
	if err = operation.Close(); err != nil {
		preserveGenerationPin = true
		_ = operation.Freeze(err)
		_ = catalog.BlockGC()
		r.fail(&storage.Fault{Code: storage.FaultIO, Cause: err})
		return err
	}
	return nil
}

// ReceiveSnapshot先安装完整仓库generation，再把原始MsgSnap交给Raft owner。
func (r *Runner) ReceiveSnapshot(ctx context.Context, source SnapshotSource, message raftpb.Message) error {
	if r != nil && r.identity.Join != nil {
		return ErrPeerRejected
	}
	return r.receiveSnapshot(ctx, nil, 0, source, message)
}

func (r *Runner) ReceivePeerSnapshot(ctx context.Context, peer PeerContext, message raftpb.Message, source SnapshotSource) error {
	if r == nil || ctx == nil {
		return ErrSnapshotTransferUnsupported
	}
	epoch := r.runtime.epoch()
	if err := r.validatePeerHeader(peer, message, epoch, true); err != nil {
		return err
	}
	return r.receiveSnapshot(ctx, &peer, epoch, source, message)
}

func (r *Runner) receiveSnapshot(ctx context.Context, peer *PeerContext, peerEpoch uint64, source SnapshotSource, message raftpb.Message) (retErr error) {
	if r == nil || ctx == nil || source == nil || message.Type != raftpb.MsgSnap || message.Snapshot == nil || message.To != r.identity.ReplicaID {
		return ErrSnapshotTransferUnsupported
	}
	if peer != nil && (peerEpoch == 0 || r.runtime.epoch() != peerEpoch) {
		return ErrStopped
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if !r.beginSnapshotWorker() {
		return ErrStopped
	}
	position := queue.Position{Index: message.Snapshot.Metadata.Index}
	span := startSnapshotOperation(r.options.OperationObserver, ctx, r.identity.Scope, SnapshotPhaseTransfer)
	defer func() {
		result := ObserveApplied
		if retErr != nil {
			result = ObserveFailed
		}
		span.end(result, position, message.Snapshot.Metadata.Term)
	}()
	defer r.endSnapshotWorker()
	r.bodyStoreMu.RLock()
	catalog := r.catalog
	r.bodyStoreMu.RUnlock()
	epoch := r.runtime.epoch()
	if err := r.runtime.snapshotBegin(epoch); err != nil {
		return err
	}
	defer r.runtime.snapshotDone(epoch)
	workCtx, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(r.snapshotOpsContext, cancel)
	defer func() { stop(); cancel() }()
	workCtx = storage.WithSnapshotProgress(workCtx, func(string) error { return r.runtime.snapshotProgress(epoch) })
	metadata := message.Snapshot.Metadata
	manifest, err := source.SnapshotManifest(workCtx, metadata.Index)
	if err != nil {
		return err
	}
	if manifest.Index != metadata.Index || manifest.Term != metadata.Term || manifest.ConfState.Equivalent(metadata.ConfState) != nil {
		return fmt.Errorf("incoming MsgSnap metadata与generation不匹配")
	}
	key, err := storage.SnapshotLookupKey(manifest.Scope, manifest.Index, manifest.Term, manifest.ConfState)
	if err != nil || string(message.Snapshot.Data) != key {
		return errors.Join(storage.ErrSnapshotConflict, err, errors.New("incoming MsgSnap缺少规范lookup key"))
	}
	repo, err := storage.OpenSnapshotRepository(r.directory, storage.DefaultSnapshotRepositoryLimits())
	if err != nil {
		return err
	}
	operation, err := r.directory.AcquireOperation()
	if err != nil {
		return err
	}
	if peer != nil {
		repo = repo.CheckingReceive(func(info storage.StateSnapshotInfo) error {
			if info.Scope != r.identity.Scope || r.runtime.epoch() != peerEpoch || !r.runtime.enabled.Load() {
				return ErrPeerRejected
			}
			r.bodyStoreMu.RLock()
			current, _, err := r.state.CommittedView()
			r.bodyStoreMu.RUnlock()
			if err != nil {
				return err
			}
			return r.admitVerifiedSnapshot(current, *peer, message, &info.Meta, func() error { return nil })
		})
	}
	if err = source.CopyTo(workCtx, manifest, repo); err != nil {
		if !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) {
			r.emitStorageFailure(Event{Kind: "STORAGE_FAILURE", Position: position, Term: metadata.Term, Failure: FailureSnapshotTransfer})
		}
		if snapshotOperationUnknown(err) {
			_ = operation.Freeze(err)
			_ = catalog.BlockGC()
			r.fail(&storage.Fault{Code: storage.FaultIO, Cause: err})
			return err
		}
		return errors.Join(err, operation.Close())
	}
	generation, err := repo.ReadGeneration(workCtx, manifest)
	if err != nil {
		if !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) {
			r.emitStorageFailure(Event{Kind: "STORAGE_FAILURE", Position: position, Term: metadata.Term, Failure: FailureSnapshotInstall})
		}
		if snapshotOperationUnknown(err) {
			_ = operation.Freeze(err)
			_ = catalog.BlockGC()
			r.fail(&storage.Fault{Code: storage.FaultIO, Cause: err})
			return err
		}
		return errors.Join(err, operation.Close())
	}
	if err = operation.Close(); err != nil {
		_ = operation.Freeze(err)
		return err
	}
	if err = storage.ReportSnapshotProgress(workCtx, "snapshot-before-step"); err != nil {
		return err
	}
	copy, err := cloneMessage(message)
	if err != nil {
		return err
	}
	request := ownerRequest{kind: requestStep, ctx: workCtx, epoch: peerEpoch, message: &copy}
	if peer != nil {
		if err = r.validatePeerHeader(*peer, copy, peerEpoch, true); err != nil {
			return err
		}
		request.kind = requestPeerSnapshotStep
		request.peer = *peer
		request.receivedSnapshotMeta = &generation.Rows.Info.Meta
	}
	_, err = r.callSynchronous(request)
	return err
}

func (r *Runner) startSnapshotTransfer(epoch uint64, message raftpb.Message) {
	reportFailure := func() {
		_ = r.runtime.run(epoch, func() error {
			r.node.ReportSnapshot(message.To, raft.SnapshotFailure)
			return nil
		})
	}
	if r.options.SnapshotTransport == nil || message.Snapshot == nil {
		reportFailure()
		return
	}
	if !peerConfMember(message.Snapshot.Metadata.ConfState, message.To) {
		// Raft只会恢复含本机ID的快照。若最新压缩锚点早于加learner，
		// 从当前已应用合同重新发布快照，让下一次Raft发送携带真实新配置。
		state, _, err := r.state.CommittedView()
		if err == nil && state.Membership.Plan.NewReplicaID == message.To && state.Membership.Phase >= queue.ReplicaMembershipLearner && peerConfMember(state.ConfState, message.To) {
			r.refreshJoinSnapshot(epoch)
		}
		reportFailure()
		return
	}
	manifest, err := r.snapshotManifestForMessage(message.Snapshot, epoch)
	if err != nil {
		if snapshotOperationUnknown(err) {
			r.bodyStoreMu.RLock()
			catalog := r.catalog
			r.bodyStoreMu.RUnlock()
			_ = catalog.BlockGC()
			r.fail(&storage.Fault{Code: storage.FaultIO, Cause: err})
		}
		reportFailure()
		return
	}
	// helper保护跨过返回到worker登记；worker自己的pin接管后撤掉这份临时保护。
	defer r.unpinSnapshotGeneration(manifest.Generation)
	operation, err := r.directory.AcquireOperation()
	if err != nil {
		reportFailure()
		return
	}
	catalog := r.catalog
	cleanupSetup := func(pin storage.BodyProtection) {
		var cleanupErr error
		if pin != (storage.BodyProtection{}) {
			cleanupErr = catalog.Release(pin)
		}
		cleanupErr = errors.Join(cleanupErr, operation.Close())
		if cleanupErr != nil {
			if pin != (storage.BodyProtection{}) {
				_ = catalog.Freeze(pin)
			}
			_ = catalog.BlockGC()
			_ = operation.Freeze(cleanupErr)
			r.fail(&storage.Fault{Code: storage.FaultIO, Cause: cleanupErr})
		}
	}
	pin, err := catalog.Protect(storage.BodyPinTransfer, snapshotRootIDs(manifest))
	if err != nil {
		cleanupSetup(storage.BodyProtection{})
		reportFailure()
		return
	}
	if !r.beginSnapshotWorker() {
		cleanupSetup(pin)
		reportFailure()
		return
	}
	copy, cloneErr := cloneMessage(message)
	if cloneErr != nil {
		r.endSnapshotWorker()
		cleanupSetup(pin)
		reportFailure()
		return
	}
	if !r.pinSnapshotGeneration(manifest.Generation) {
		r.endSnapshotWorker()
		cleanupSetup(pin)
		reportFailure()
		return
	}
	position := queue.Position{Index: message.Snapshot.Metadata.Index}
	span := startSnapshotOperation(r.options.OperationObserver, context.Background(), r.identity.Scope, SnapshotPhaseTransfer)
	go func() {
		spanResult := ObserveApplied
		defer func() { span.end(spanResult, position, message.Snapshot.Metadata.Term) }()
		defer r.endSnapshotWorker()
		preserveGenerationPin := false
		defer func() {
			if !preserveGenerationPin {
				r.unpinSnapshotGeneration(manifest.Generation)
			}
		}()
		ctx, cancel := context.WithCancel(r.snapshotOpsContext)
		defer cancel()
		err := r.options.SnapshotTransport.TransferSnapshot(ctx, r.directory.Identity(), r.directory.RunID(), epoch, copy, manifest, r)
		if err != nil {
			spanResult = ObserveFailed
			if !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) {
				r.emitStorageFailure(Event{Kind: "STORAGE_FAILURE", Position: position, Term: message.Snapshot.Metadata.Term, Failure: FailureSnapshotTransfer})
			}
		}
		if err != nil && snapshotOperationUnknown(err) {
			preserveGenerationPin = true
			_ = catalog.Freeze(pin)
			_ = catalog.BlockGC()
			_ = operation.Freeze(err)
			r.fail(&storage.Fault{Code: storage.FaultIO, Cause: err})
			return
		}
		cleanupErr := errors.Join(catalog.Release(pin), operation.Close())
		if cleanupErr != nil {
			spanResult = ObserveFailed
			r.emitStorageFailure(Event{Kind: "STORAGE_FAILURE", Position: position, Term: message.Snapshot.Metadata.Term, Failure: FailureSnapshotTransfer})
			preserveGenerationPin = true
			_ = catalog.Freeze(pin)
			_ = catalog.BlockGC()
			_ = operation.Freeze(cleanupErr)
			r.fail(&storage.Fault{Code: storage.FaultIO, Cause: cleanupErr})
			return
		}
		requestCtx := context.Background()
		report := ownerRequest{kind: requestSnapshotReport, ctx: requestCtx, epoch: epoch, snapshotPeer: copy.To, snapshotSuccess: err == nil, reply: make(chan ownerReply, 1)}
		select {
		case r.inbox <- report:
		case <-r.ownerQuiesced:
		case <-r.done:
		}
	}()
}

func (r *Runner) refreshJoinSnapshot(epoch uint64) {
	if !r.joinSnapshotBuilding.CompareAndSwap(false, true) {
		return
	}
	if !r.beginSnapshotWorker() {
		r.joinSnapshotBuilding.Store(false)
		return
	}
	go func() {
		defer r.endSnapshotWorker()
		defer r.joinSnapshotBuilding.Store(false)
		ctx := r.snapshotOpsContext
		if epoch != r.runtime.epoch() || ctx.Err() != nil {
			return
		}
		// 发布成功已在 owner 内压缩，后续发送仍由 Raft 检查目标成员。
		_, err := r.CreateSnapshot(ctx, DefaultSnapshotCandidateLimits())
		if err != nil && ctx.Err() == nil && epoch == r.runtime.epoch() {
			r.emitStorageFailure(Event{Kind: "STORAGE_FAILURE", Failure: FailureSnapshotTransfer})
		}
	}()
}

func (r *Runner) snapshotManifestForMessage(snapshot *raftpb.Snapshot, epoch uint64) (result storage.SnapshotManifest, retErr error) {
	if snapshot == nil {
		return storage.SnapshotManifest{}, storage.ErrSnapshotFormat
	}
	if err := r.runtime.snapshotBegin(epoch); err != nil {
		return storage.SnapshotManifest{}, err
	}
	defer r.runtime.snapshotDone(epoch)
	metadata := snapshot.Metadata
	ctx := storage.WithSnapshotProgress(context.Background(), func(string) error { return r.runtime.snapshotProgress(epoch) })
	r.bodyStoreMu.RLock()
	catalog := r.catalog
	r.bodyStoreMu.RUnlock()
	operation, err := r.directory.AcquireOperation()
	if err != nil {
		return storage.SnapshotManifest{}, err
	}
	operationFinished := false
	defer func() {
		if !operationFinished {
			if closeErr := operation.Close(); closeErr != nil {
				retErr = errors.Join(retErr, closeErr)
				if snapshotOperationUnknown(closeErr) {
					_ = operation.Freeze(closeErr)
					_ = catalog.BlockGC()
					r.fail(&storage.Fault{Code: storage.FaultIO, Cause: closeErr})
				}
			}
		}
		if retErr != nil {
			result = storage.SnapshotManifest{}
		}
	}()
	repo, err := storage.OpenSnapshotRepository(r.directory, storage.DefaultSnapshotRepositoryLimits())
	if err != nil {
		return storage.SnapshotManifest{}, err
	}
	manifest, err := repo.Lookup(ctx, metadata.Index, metadata.Term, metadata.ConfState)
	if err != nil || manifest == nil {
		return storage.SnapshotManifest{}, errors.Join(err, storage.ErrSnapshotMissing)
	}
	key, err := storage.SnapshotLookupKey(manifest.Scope, manifest.Index, manifest.Term, manifest.ConfState)
	if err != nil || string(snapshot.Data) != key {
		return storage.SnapshotManifest{}, errors.Join(storage.ErrSnapshotConflict, err)
	}
	if !r.pinSnapshotGeneration(manifest.Generation) {
		return storage.SnapshotManifest{}, storage.ErrBodyCatalogHeld
	}
	if _, err = repo.ReadGeneration(ctx, *manifest); err != nil {
		if snapshotOperationUnknown(err) {
			operationFinished = true
			_ = operation.Freeze(err)
			_ = catalog.BlockGC()
			r.fail(&storage.Fault{Code: storage.FaultIO, Cause: err})
		} else {
			r.unpinSnapshotGeneration(manifest.Generation)
		}
		return storage.SnapshotManifest{}, err
	}
	if err = operation.Close(); err != nil {
		operationFinished = true
		_ = operation.Freeze(err)
		_ = catalog.BlockGC()
		r.fail(&storage.Fault{Code: storage.FaultIO, Cause: err})
		return storage.SnapshotManifest{}, err
	}
	operationFinished = true
	return *manifest, nil
}
