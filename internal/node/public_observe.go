package node

import (
	"context"
	"errors"
	"io"
	"math"
	"net/http"
	"net/url"
	"os"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/dong123444/RivetMQ/internal/logcodec"
	"github.com/dong123444/RivetMQ/internal/partition"
	"github.com/dong123444/RivetMQ/internal/queue"
	"github.com/dong123444/RivetMQ/internal/storage"
	"github.com/dong123444/RivetMQ/telemetry"
	"go.opentelemetry.io/otel/attribute"
	oteltrace "go.opentelemetry.io/otel/trace"
)

// ObservationOptions 配置公共观测的环境、导出端点和固定资源预算。
type ObservationOptions struct {
	Environment      string    `json:"environment"`
	OTLPHTTPEndpoint string    `json:"otlp_http_endpoint,omitempty"`
	QueueCapacity    int       `json:"queue_capacity,omitempty"`
	SeriesLimit      int       `json:"series_limit,omitempty"`
	SampleRatio      float64   `json:"sample_ratio,omitempty"`
	Writer           io.Writer `json:"-"`
}

// Validate 检查序列化配置，不启动 worker 或触碰 exporter。
func (o *ObservationOptions) Validate() error {
	if o == nil {
		return nil
	}
	if strings.TrimSpace(o.Environment) != o.Environment || o.Environment == "" || len(o.Environment) > 128 {
		return errors.New("environment必须是1到128字节的固定值")
	}
	if o.QueueCapacity < 0 || o.QueueCapacity > 1024 || o.SeriesLimit < 0 || o.SeriesLimit > 100000 || math.IsNaN(o.SampleRatio) || o.SampleRatio < 0 || o.SampleRatio > 1 {
		return errors.New("观测队列、series或采样预算无效")
	}
	if o.SeriesLimit != 0 && o.SeriesLimit < 412 {
		return errors.New("series_limit低于固定指标基线")
	}
	if o.OTLPHTTPEndpoint != "" {
		endpoint, err := url.Parse(o.OTLPHTTPEndpoint)
		if err != nil || endpoint.Host == "" || endpoint.User != nil || endpoint.RawQuery != "" || endpoint.Fragment != "" || endpoint.Scheme != "http" && endpoint.Scheme != "https" || endpoint.Path != "" && endpoint.Path != "/" && endpoint.Path != "/v1/traces" {
			return errors.New("otlp_http_endpoint必须是合法OTLP HTTP端点")
		}
	}
	return nil
}

type publicObserver struct {
	recorder       *telemetry.Recorder
	ctx            context.Context
	cancel         context.CancelFunc
	done           chan struct{}
	collectMu      sync.Mutex
	mu             sync.Mutex
	scopes         map[observationScope]struct{}
	taskCounts     map[observationScope]observedTaskCounts
	taskCursor     int
	storageSamples map[observationScope]observedPhysicalUsage
	storageCursor  int
	diskFree       storage.UsageValue
	diskObservedAt time.Time
	diskSource     string
}

type observationScope struct {
	queueUID     string
	partitionUID string
}

type publicPartitionEventSink struct {
	recorder *telemetry.Recorder
}

type publicOperationObserver struct {
	recorder *telemetry.Recorder
}

type publicOperationSpan struct {
	span          oteltrace.Span
	recorder      *telemetry.Recorder
	operation     telemetry.Operation
	queueUID      string
	partitionUID  string
	started       time.Time
	snapshotPhase string
	once          sync.Once
}

func (o publicOperationObserver) StartSnapshot(ctx context.Context, scope logcodec.Scope, phase partition.SnapshotObservationPhase) partition.OperationSpan {
	if o.recorder == nil || ctx == nil || phase != partition.SnapshotPhaseTransfer && phase != partition.SnapshotPhaseInstall {
		return nil
	}
	queueUID, partitionUID := string(scope.QueueUID), string(scope.PartitionUID)
	if !o.recorder.RegisterScope(queueUID, partitionUID) {
		return nil
	}
	_, span := o.recorder.Tracer().Start(ctx, string(partition.ObserveSnapshot), oteltrace.WithAttributes(
		attribute.String("queue_uid", queueUID),
		attribute.String("partition_uid", partitionUID),
		attribute.String("snapshot.phase", string(phase)),
	))
	return &publicOperationSpan{span: span, recorder: o.recorder, operation: telemetry.OperationSnapshot, queueUID: queueUID, partitionUID: partitionUID, started: time.Now(), snapshotPhase: string(phase)}
}

func (o publicOperationObserver) StartOperation(ctx context.Context, operation partition.ObservationOperation, scope logcodec.Scope) (context.Context, partition.OperationSpan) {
	if o.recorder == nil || ctx == nil {
		return ctx, nil
	}
	queueUID, partitionUID := string(scope.QueueUID), string(scope.PartitionUID)
	if !o.recorder.RegisterScope(queueUID, partitionUID) {
		return ctx, nil
	}
	child, span := o.recorder.Tracer().Start(ctx, string(operation), oteltrace.WithAttributes(
		attribute.String("queue_uid", queueUID),
		attribute.String("partition_uid", partitionUID),
	))
	return child, &publicOperationSpan{span: span, recorder: o.recorder, operation: telemetry.Operation(operation), queueUID: queueUID, partitionUID: partitionUID, started: time.Now()}
}

func (s *publicOperationSpan) End(result partition.ObservationResult, position queue.Position, term uint64) {
	if s == nil {
		return
	}
	s.once.Do(func() {
		if s.span != nil {
			attrs := []attribute.KeyValue{attribute.String("result", string(result))}
			if position.Index <= math.MaxInt64 {
				attrs = append(attrs, attribute.Int64("raft.index", int64(position.Index)))
			}
			if position.Ordinal <= math.MaxInt32 {
				attrs = append(attrs, attribute.Int64("raft.ordinal", int64(position.Ordinal)))
			}
			if term <= math.MaxInt64 {
				attrs = append(attrs, attribute.Int64("raft.term", int64(term)))
			}
			s.span.SetAttributes(attrs...)
			s.span.End()
		}
		if s.recorder != nil {
			s.recorder.Record(telemetry.Event{
				QueueUID: s.queueUID, PartitionUID: s.partitionUID,
				Position: telemetry.Position{Index: position.Index, Ordinal: position.Ordinal}, Term: term,
				Operation: s.operation, Code: telemetry.ResultCode(result), Duration: time.Since(s.started),
			})
		}
	})
}

func (s publicPartitionEventSink) Emit(event partition.Event) {
	if s.recorder == nil {
		return
	}
	queueUID, partitionUID := string(event.QueueUID), string(event.PartitionUID)
	if queueUID != "" && !s.recorder.RegisterScope(queueUID, partitionUID) {
		return
	}
	result := telemetry.ResultCode(event.Result)
	if event.Result == "" {
		result = observationApplyResult(event.Code)
	}
	if result != telemetry.ResultApplied && result != telemetry.ResultRejected && result != telemetry.ResultUnknown && result != telemetry.ResultFailed && result != telemetry.ResultAccepted && result != telemetry.ResultNotLeader && result != telemetry.ResultNodeOverloaded && result != telemetry.ResultApplyBackpressure && result != telemetry.ResultTooManyWaiters && result != telemetry.ResultRateLimited {
		result = telemetry.ResultFailed
	}
	output := telemetry.Event{
		QueueUID: string(event.QueueUID), PartitionUID: string(event.PartitionUID),
		Position: telemetry.Position{Index: event.Position.Index, Ordinal: event.Position.Ordinal}, Term: event.Term,
		Operation: telemetry.OperationRaftApply, Code: result, Duration: event.Duration,
	}
	switch event.Kind {
	case "APPLY":
		output.Signal = telemetry.SignalOperation
	case "STORAGE_STAGE":
		output.Signal = telemetry.SignalStorageStage
		output.Stage = telemetry.StorageStage(event.Stage)
		// 阶段耗时只表示采到了时长，真实故障由 STORAGE_FAILURE 单独记录。
		output.Code = telemetry.ResultAccepted
	case "CLAIM":
		output.Signal = telemetry.SignalDeliveryCount
		output.DeliveryCount = event.DeliveryCount
	case "EXPIRE":
		if event.Result != partition.ObserveApplied {
			return
		}
		output.Signal = telemetry.SignalLeaseExpired
	case "ACK":
		if event.LateACK == "" {
			return
		}
		output.Signal = telemetry.SignalLateACK
		output.LateACK = telemetry.LateACKResult(event.LateACK)
	case "ADMISSION_REJECT":
		output.Signal = telemetry.SignalAdmission
		output.Admission = admissionMetricReason(event.Admission)
	case "STORAGE_FAILURE":
		output.Signal = telemetry.SignalStorageFailure
		output.Failure = telemetry.StorageFailure(event.Failure)
	default:
		return
	}
	s.recorder.Record(output)
}

func admissionMetricReason(reason partition.AdmissionRejectReason) telemetry.AdmissionReason {
	switch reason {
	case partition.AdmissionRejectPendingEntries:
		return telemetry.AdmissionPendingEntries
	case partition.AdmissionRejectPendingBytes:
		return telemetry.AdmissionPendingBytes
	case partition.AdmissionRejectApplyLagSoft:
		return telemetry.AdmissionApplyLagSoft
	case partition.AdmissionRejectApplyLagHard:
		return telemetry.AdmissionApplyLagHard
	case partition.AdmissionRejectNodePublishBytes:
		return telemetry.AdmissionNodePublish
	default:
		return ""
	}
}

func observationApplyResult(code string) telemetry.ResultCode {
	switch queue.ResultCode(code) {
	case queue.CodeApplied, queue.CodeAlreadyApplied:
		return telemetry.ResultApplied
	case queue.CodeStaleFence, queue.CodeConflict, queue.CodeInvalidState, queue.CodeNotFound, queue.CodeQueueIDMismatch, queue.CodeQueueDeleted, queue.CodeInvalidCommand:
		return telemetry.ResultRejected
	default:
		return telemetry.ResultFailed
	}
}

// publicPartitionEventSink 返回仅持 recorder 的无阻塞分区事件适配器。
func (r *Runtime) publicPartitionEventSink() partition.EventSink {
	if r == nil || r.observer == nil || r.observer.recorder == nil {
		return nil
	}
	return publicPartitionEventSink{recorder: r.observer.recorder}
}

func (r *Runtime) publicOperationObserver() partition.OperationObserver {
	if r == nil || r.observer == nil || r.observer.recorder == nil {
		return nil
	}
	return publicOperationObserver{recorder: r.observer.recorder}
}

func (r *Runtime) startPublicObservation() error {
	if r == nil || r.options.Public == nil || r.options.Public.Observability == nil {
		return nil
	}
	options := r.options.Public.Observability
	if err := options.Validate(); err != nil {
		return err
	}
	writer := options.Writer
	if writer == nil {
		writer = os.Stderr
	}
	identity := telemetry.Identity{ClusterUID: string(r.options.ClusterUID), NodeUID: string(r.options.NodeUID), Component: "broker", Environment: options.Environment}
	recorder, err := telemetry.New(telemetry.Options{
		Identity: identity, QueueCapacity: options.QueueCapacity, SeriesLimit: options.SeriesLimit,
		Writer: writer, OTLPHTTPEndpoint: options.OTLPHTTPEndpoint, SampleRatio: options.SampleRatio,
	})
	if err != nil {
		return err
	}
	ctx, cancel := context.WithCancel(r.ctx)
	observer := &publicObserver{recorder: recorder, ctx: ctx, cancel: cancel, done: make(chan struct{}), scopes: make(map[observationScope]struct{})}
	r.observer = observer
	go observer.run(r)
	return nil
}

func (r *Runtime) publicMetricsHandler() http.Handler {
	if r == nil || r.observer == nil || r.observer.recorder == nil {
		return nil
	}
	return r.observer.recorder.MetricsHandler()
}

func (r *Runtime) closePublicObservation(ctx context.Context) error {
	if r == nil || r.observer == nil {
		return nil
	}
	if ctx == nil {
		return errors.New("观测Close context不能为空")
	}
	observer := r.observer
	observer.cancel()
	select {
	case <-observer.done:
	case <-ctx.Done():
		return ctx.Err()
	}
	return observer.recorder.Close(ctx)
}

func (o *publicObserver) run(r *Runtime) {
	defer close(o.done)
	_ = o.collect(r)
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-o.ctx.Done():
			return
		case <-ticker.C:
			_ = o.collect(r)
		}
	}
}

func (o *publicObserver) collect(r *Runtime) error {
	if o == nil || r == nil || o.recorder == nil {
		return telemetry.ErrInvalidOption
	}
	o.collectMu.Lock()
	defer o.collectMu.Unlock()
	return o.collectSnapshot(r)
}

func (o *publicObserver) collectSnapshot(r *Runtime) error {
	if o == nil || r == nil || o.recorder == nil {
		return telemetry.ErrInvalidOption
	}
	metaObservedAt := time.Now()
	metaStatus := r.MetaStatus()
	node := telemetry.NodeSnapshot{
		Leader: metaStatus.Leader, Ready: metaStatus.Ready, ResourceBlocked: metaStatus.ResourceBlocked,
		LeaderID: metaStatus.LeaderID, Term: metaStatus.Term, Commit: metaStatus.CommitIndex,
		Applied: metaStatus.AppliedIndex, Persisted: metaStatus.PersistedIndex,
		LocalElections:   metaStatus.LocalElections,
		PendingProposals: nonnegativeCount(metaStatus.PendingProposals), PendingReads: nonnegativeCount(metaStatus.PendingReads), PendingBytes: metaStatus.PendingBytes,
		InflightPublishBytes: r.publishBudget.InFlightBytes(), QuerySlots: uint64(len(r.dataReadSlots)), QueryBytes: r.dataReadBytes.Load(),
	}
	if metaStatus.QuorumKnown && metaStatus.QuorumRemaining > 0 && metaStatus.QuorumRemaining <= 5*time.Second {
		node.QuorumKnown = true
		node.QuorumExpiresAt = metaObservedAt.Add(metaStatus.QuorumRemaining)
	}
	if node.Commit > node.Applied {
		node.ApplyLagEntries = node.Commit - node.Applied
	}
	if r.claimBudget != nil {
		node.ClaimWaiters, node.ClaimActiveBytes = r.claimBudget.Snapshot()
		node.ClaimPeakBytes = r.claimBudget.PeakBytes()
	}
	if r.snapshotBudget != nil {
		node.SnapshotTransfers = r.snapshotBudget.InFlight()
	}

	r.groupsMu.RLock()
	groups := make([]*managedGroup, 0, len(r.groups))
	for _, group := range r.groups {
		if group != nil && group.runner != nil {
			groups = append(groups, group)
		}
	}
	r.groupsMu.RUnlock()
	sort.Slice(groups, func(i, j int) bool {
		a, b := groups[i].plan.scope, groups[j].plan.scope
		if a.QueueUID != b.QueueUID {
			return a.QueueUID < b.QueueUID
		}
		return a.PartitionUID < b.PartitionUID
	})
	limit := o.recorder.ScopeLimit()
	o.mu.Lock()
	if o.scopes == nil {
		o.scopes = make(map[observationScope]struct{})
	}
	selectedGroups := make([]*managedGroup, 0, min(len(groups), limit))
	for _, group := range groups {
		scope := observationScope{queueUID: string(group.plan.scope.QueueUID), partitionUID: string(group.plan.scope.PartitionUID)}
		if _, selected := o.scopes[scope]; !selected {
			if len(o.scopes) >= limit {
				continue
			}
			// 与事件共用实际scope登记，预算满时仍允许更新节点及已登记分区快照。
			if !o.recorder.RegisterScope(scope.queueUID, scope.partitionUID) {
				continue
			}
			o.scopes[scope] = struct{}{}
		}
		selectedGroups = append(selectedGroups, group)
	}
	queryGroups := make([]*managedGroup, 0, min(len(selectedGroups), publicTaskQueriesPerTick))
	storageGroups := make([]*managedGroup, 0, min(len(selectedGroups), publicPhysicalUsagePerTick))
	if len(selectedGroups) != 0 {
		start := o.taskCursor % len(selectedGroups)
		count := min(len(selectedGroups), publicTaskQueriesPerTick)
		for i := 0; i < count; i++ {
			queryGroups = append(queryGroups, selectedGroups[(start+i)%len(selectedGroups)])
		}
		o.taskCursor = (start + count) % len(selectedGroups)
		storageStart := o.storageCursor % len(selectedGroups)
		storageCount := min(len(selectedGroups), publicPhysicalUsagePerTick)
		for i := 0; i < storageCount; i++ {
			storageGroups = append(storageGroups, selectedGroups[(storageStart+i)%len(selectedGroups)])
		}
		o.storageCursor = (storageStart + storageCount) % len(selectedGroups)
	}
	o.mu.Unlock()

	queryContext := o.ctx
	if queryContext == nil {
		queryContext = context.Background()
	}
	counts := o.sampleTaskCounts(r, queryContext, queryGroups)
	physical := o.samplePartitionPhysicalUsage(queryContext, storageGroups)
	diskObservedAt := time.Now()
	disk, _ := storage.ObserveDiskAvailable(queryContext, r.options.DataDir, publicPhysicalUsageTimeout)
	o.mu.Lock()
	if o.taskCounts == nil {
		o.taskCounts = make(map[observationScope]observedTaskCounts)
	}
	for _, group := range queryGroups {
		scope := observationScope{queueUID: string(group.plan.scope.QueueUID), partitionUID: string(group.plan.scope.PartitionUID)}
		if sample, ok := counts[scope]; ok {
			o.taskCounts[scope] = sample.withPrevious(o.taskCounts[scope])
		} else {
			delete(o.taskCounts, scope)
		}
	}
	if o.storageSamples == nil {
		o.storageSamples = make(map[observationScope]observedPhysicalUsage)
	}
	for _, group := range storageGroups {
		scope := observationScope{queueUID: string(group.plan.scope.QueueUID), partitionUID: string(group.plan.scope.PartitionUID)}
		if sample, ok := physical[scope]; ok {
			o.storageSamples[scope] = sample
		} else {
			o.storageSamples[scope] = observedPhysicalUsage{observedAt: time.Now()}
		}
	}
	o.diskFree, o.diskObservedAt, o.diskSource = disk, diskObservedAt, r.options.DataDir
	if o.diskObservedAt.IsZero() {
		o.diskObservedAt = time.Now()
	}
	if o.diskObservedAt.Add(publicPhysicalUsageTTL).Before(time.Now()) {
		o.diskFree = storage.UsageValue{}
	}
	partitions := make([]telemetry.PartitionSnapshot, 0, len(selectedGroups))
	snapshotNow := time.Now()
	for _, group := range selectedGroups {
		scope := observationScope{queueUID: string(group.plan.scope.QueueUID), partitionUID: string(group.plan.scope.PartitionUID)}
		statusObservedAt := time.Now()
		status := group.runner.ResourceStatus()
		part := telemetry.PartitionSnapshot{
			QueueUID: scope.queueUID, PartitionUID: scope.partitionUID,
			Leader: status.Leader, Ready: status.Ready, ResourceBlocked: status.ResourceBlocked,
			Term: status.Term, Commit: status.Commit, Applied: status.Applied, Persisted: status.PersistedIndex,
			SnapshotIndex: status.SnapshotIndex, PendingProposals: status.PendingProposals, PendingBytes: status.PendingBytes,
			Waiters: status.Waiters, ApplyLagEntries: status.ApplyLagEntries, ApplyLagBytes: status.ApplyLagBytes,
			SnapshotTransfers: status.SnapshotWorkers,
			TaskCountsKnown:   false, OldestAgeKnown: false, StorageBytesKnown: false,
			LocalElections: status.LocalElections,
		}
		if status.QuorumKnown && status.QuorumRemaining > 0 && status.QuorumRemaining <= 5*time.Second {
			part.QuorumKnown = true
			part.QuorumExpiresAt = statusObservedAt.Add(status.QuorumRemaining)
		}
		if sample, ok := o.taskCounts[scope]; ok && publicObservationFresh(snapshotNow, sample.observedAt, publicTaskCountsTTL) {
			part.Available = sample.counts.Available
			part.Leased = sample.counts.Leased
			part.RetryPending = sample.counts.RetryPending
			part.DLQ = sample.counts.DLQ
			part.Completed = sample.counts.Completed
			part.Discarded = sample.counts.Discarded
			part.TaskCountsKnown = !sample.countsUnknown
			part.TaskCountsExpiresAt = sample.observedAt.Add(publicTaskCountsTTL)
			if status.Leader && status.Term == sample.term && sample.readyKnown {
				part.OldestAvailableAgeKnown = true
				part.OldestAvailableSeconds = sample.observedAt.Sub(sample.firstSeen).Seconds()
			}
		} else {
			delete(o.taskCounts, scope)
		}
		if sample, ok := o.storageSamples[scope]; ok && publicObservationFresh(snapshotNow, sample.observedAt, publicPhysicalUsageTTL) {
			part.StorageExpiresAt = sample.observedAt.Add(publicPhysicalUsageTTL)
			part.WALBytes, part.WALBytesKnown = sample.usage.WAL.Bytes, sample.usage.WAL.Known
			part.StateBytes, part.StateBytesKnown = sample.usage.ActiveState.Bytes, sample.usage.ActiveState.Known
			part.LiveBodyBytes, part.LiveBodyBytesKnown = sample.usage.LiveBody.Bytes, sample.usage.LiveBody.Known
			part.SnapshotBytes, part.SnapshotBytesKnown = sample.usage.RetainedSnapshot.Bytes, sample.usage.RetainedSnapshot.Known
			part.ReferencedBodyBytes, part.ReferencedBodyBytesKnown = sample.usage.ReferencedBody.Bytes, sample.usage.ReferencedBody.Known
			part.ReclaimableBytes, part.ReclaimableBytesKnown = sample.usage.ReclaimableBody.Bytes, sample.usage.ReclaimableBody.Known
		}
		partitions = append(partitions, part)
	}
	if publicObservationFresh(snapshotNow, o.diskObservedAt, publicPhysicalUsageTTL) {
		node.DiskFreeBytes, node.DiskFreeKnown = o.diskFree.Bytes, o.diskFree.Known
		node.DiskFreeExpiresAt = o.diskObservedAt.Add(publicPhysicalUsageTTL)
	}
	o.mu.Unlock()
	return o.recorder.UpdateSnapshot(telemetry.Snapshot{Node: node, Partitions: partitions})
}

func nonnegativeCount(value int) uint64 {
	if value <= 0 {
		return 0
	}
	return uint64(value)
}
