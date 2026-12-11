package telemetry

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"math"
	"net/http"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/common/expfmt"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
)

var (
	ErrInvalidOption = errors.New("telemetry 配置无效")
	ErrScopeLimit    = errors.New("telemetry scope 或 series 超出预算")
	ErrInvalidEvent  = errors.New("telemetry event 无效")
)

const (
	defaultQueueCapacity    = 256
	maxQueueCapacity        = 1024
	defaultSeriesLimit      = 4096
	maxSeriesLimit          = 100000
	defaultHTTPTimeout      = 5 * time.Second
	maxIdentityBytes        = 128
	maxEventBytes           = 2048
	maxEventStringBytes     = 128
	maxMetricsResponseBytes = 8 << 20
	slowStorageStageLog     = 50 * time.Millisecond
)

type Identity struct {
	ClusterUID  string
	NodeUID     string
	Component   string
	Environment string
}

type Options struct {
	Identity         Identity
	QueueCapacity    int
	SeriesLimit      int
	Writer           io.Writer
	OTLPHTTPEndpoint string
	HTTPTimeout      time.Duration
	SampleRatio      float64
}

type Operation string

const (
	OperationPublish    Operation = "publish"
	OperationClaim      Operation = "claim"
	OperationRenew      Operation = "renew"
	OperationACK        Operation = "ack"
	OperationNACK       Operation = "nack"
	OperationExpire     Operation = "expire"
	OperationRedrive    Operation = "redrive"
	OperationSettlement Operation = "settlement"
	OperationQuery      Operation = "query"
	OperationRaftApply  Operation = "raft_apply"
	OperationSnapshot   Operation = "snapshot"
	OperationRepair     Operation = "repair"
	OperationAdmission  Operation = "admission"
)

type ResultCode string

const (
	ResultApplied           ResultCode = "applied"
	ResultRejected          ResultCode = "rejected"
	ResultUnknown           ResultCode = "unknown"
	ResultFailed            ResultCode = "failed"
	ResultAccepted          ResultCode = "accepted"
	ResultNotLeader         ResultCode = "not_leader"
	ResultNodeOverloaded    ResultCode = "node_overloaded"
	ResultApplyBackpressure ResultCode = "apply_backpressure"
	ResultTooManyWaiters    ResultCode = "too_many_waiters"
	ResultRateLimited       ResultCode = "rate_limited"
)

// Signal选择一种有界指标信号；空值仍表示默认操作事件。
type Signal string

const (
	SignalOperation      Signal = "operation"
	SignalStorageStage   Signal = "storage_stage"
	SignalDeliveryCount  Signal = "delivery_count"
	SignalLeaseExpired   Signal = "lease_expired"
	SignalLateACK        Signal = "late_ack"
	SignalAdmission      Signal = "admission_rejected"
	SignalStorageFailure Signal = "storage_failure"
)

type StorageStage string

const (
	StageWALSync       StorageStage = "wal_sync"
	StageBodyAppend    StorageStage = "body_append"
	StageDBTransaction StorageStage = "db_transaction"
)

type LateACKResult string

const (
	LateACKAccepted LateACKResult = "accepted"
	LateACKRejected LateACKResult = "rejected"
)

type AdmissionReason string

const (
	AdmissionPendingEntries AdmissionReason = "pending_entries"
	AdmissionPendingBytes   AdmissionReason = "pending_bytes"
	AdmissionApplyLagSoft   AdmissionReason = "apply_lag_soft"
	AdmissionApplyLagHard   AdmissionReason = "apply_lag_hard"
	AdmissionNodePublish    AdmissionReason = "node_publish_bytes"
)

type StorageFailure string

const (
	FailureBodyRead         StorageFailure = "body_read"
	FailureBodyMissing      StorageFailure = "body_missing"
	FailureBodyWrite        StorageFailure = "body_write"
	FailureBodyCorrupt      StorageFailure = "body_corrupt"
	FailureBodyReference    StorageFailure = "body_reference"
	FailureWALSync          StorageFailure = "wal_sync"
	FailureDBTransaction    StorageFailure = "db_transaction"
	FailureSnapshotTransfer StorageFailure = "snapshot_transfer"
	FailureSnapshotInstall  StorageFailure = "snapshot_install"
)

type Position struct {
	Index   uint64
	Ordinal uint32
}

// Event 仅允许固定 scope、位置、操作、结果与耗时字段。
type Event struct {
	QueueUID      string
	PartitionUID  string
	Position      Position
	Term          uint64
	Signal        Signal
	Operation     Operation
	Code          ResultCode
	Duration      time.Duration
	DeliveryCount uint32
	Stage         StorageStage
	LateACK       LateACKResult
	Admission     AdmissionReason
	Failure       StorageFailure
}

type NodeSnapshot struct {
	Leader, Ready, ResourceBlocked bool
	LeaderID                       uint64
	Term, Commit, Applied          uint64
	Persisted, SnapshotIndex       uint64
	LocalElections                 uint64
	QuorumKnown                    bool
	QuorumExpiresAt                time.Time
	PendingProposals, PendingReads uint64
	PendingBytes                   uint64
	InflightPublishBytes           uint64
	ClaimWaiters, ClaimActiveBytes uint64
	ClaimPeakBytes                 uint64
	QuerySlots, QueryBytes         uint64
	SnapshotTransfers              uint64
	ApplyLagEntries, ApplyLagBytes uint64
	TelemetryDropped               uint64
	DiskFreeBytes                  uint64
	DiskFreeKnown                  bool
	WALBytes, LiveBodyBytes        uint64
	StateBytes, SnapshotBytes      uint64
	ReferencedBodyBytes            uint64
	ReclaimableBytes               uint64
	WALBytesKnown, StateBytesKnown bool
	LiveBodyBytesKnown             bool
	SnapshotBytesKnown             bool
	ReferencedBodyBytesKnown       bool
	ReclaimableBytesKnown          bool
	StorageExpiresAt               time.Time
	DiskFreeExpiresAt              time.Time
	StorageBytesKnown              bool
}

type PartitionSnapshot struct {
	QueueUID, PartitionUID           string
	Leader, Ready, ResourceBlocked   bool
	TaskCountsKnown, OldestAgeKnown  bool
	OldestAvailableAgeKnown          bool
	TaskCountsExpiresAt              time.Time
	LocalElections                   uint64
	QuorumKnown                      bool
	QuorumExpiresAt                  time.Time
	Term, Commit, Applied            uint64
	Persisted, SnapshotIndex         uint64
	Available, Leased                uint64
	RetryPending, DLQ                uint64
	Completed, Discarded             uint64
	OldestAvailableSeconds           float64
	OldestLeasedSeconds              float64
	OldestRetrySeconds               float64
	PendingProposals, PendingBytes   uint64
	Waiters, ApplyLagEntries         uint64
	ApplyLagBytes, SnapshotTransfers uint64
	WALBytes, LiveBodyBytes          uint64
	StateBytes, SnapshotBytes        uint64
	ReferencedBodyBytes              uint64
	ReclaimableBytes                 uint64
	WALBytesKnown, StateBytesKnown   bool
	LiveBodyBytesKnown               bool
	SnapshotBytesKnown               bool
	ReferencedBodyBytesKnown         bool
	ReclaimableBytesKnown            bool
	StorageExpiresAt                 time.Time
	StorageBytesKnown                bool
}

type Snapshot struct {
	Node       NodeSnapshot
	Partitions []PartitionSnapshot
}

type eventEnvelope struct {
	Event Event
}

type Recorder struct {
	options       Options
	events        chan eventEnvelope
	stop          chan struct{}
	done          chan struct{}
	closed        atomic.Bool
	traceShutdown atomic.Bool
	stateMu       sync.RWMutex
	closeOnce     sync.Once

	registry       *prometheus.Registry
	metrics        *metricSet
	tracerProvider *sdktrace.TracerProvider
	spanProcessor  *boundedSpanProcessor
}

func New(options Options) (*Recorder, error) {
	if !validIdentity(options.Identity) {
		return nil, ErrInvalidOption
	}
	if options.QueueCapacity == 0 {
		options.QueueCapacity = defaultQueueCapacity
	}
	if options.SeriesLimit == 0 {
		options.SeriesLimit = defaultSeriesLimit
	}
	if options.HTTPTimeout == 0 {
		options.HTTPTimeout = defaultHTTPTimeout
	}
	if options.SampleRatio == 0 {
		options.SampleRatio = 1
	}
	if options.QueueCapacity < 1 || options.QueueCapacity > maxQueueCapacity || options.SeriesLimit < minSeriesLimit || options.SeriesLimit > maxSeriesLimit || options.HTTPTimeout < time.Millisecond || options.HTTPTimeout > time.Minute || math.IsNaN(options.SampleRatio) || options.SampleRatio < 0 || options.SampleRatio > 1 {
		return nil, ErrInvalidOption
	}
	if options.OTLPHTTPEndpoint != "" && !validOTLPEndpoint(options.OTLPHTTPEndpoint) {
		return nil, ErrInvalidOption
	}

	r := &Recorder{options: options, events: make(chan eventEnvelope, options.QueueCapacity), stop: make(chan struct{}), done: make(chan struct{}), registry: prometheus.NewRegistry()}
	r.metrics = newMetricSet(options.Identity, options.SeriesLimit, r.addDropped)
	if err := r.metrics.register(r.registry); err != nil {
		return nil, errors.Join(ErrInvalidOption, err)
	}

	providerOptions := []sdktrace.TracerProviderOption{
		sdktrace.WithSampler(sdktrace.TraceIDRatioBased(options.SampleRatio)),
		sdktrace.WithSpanLimits(sdktrace.SpanLimits{AttributeCountLimit: maxSpanAttributes, AttributeValueLengthLimit: maxAttributeValueBytes, EventCountLimit: 0, LinkCountLimit: maxSpanLinks, AttributePerEventCountLimit: 0, AttributePerLinkCountLimit: 8}),
	}
	res := resource.NewSchemaless(attribute.String("service.name", options.Identity.Component), attribute.String("service.instance.id", options.Identity.NodeUID), attribute.String("deployment.environment.name", options.Identity.Environment), attribute.String("rivetmq.cluster.uid", options.Identity.ClusterUID))
	providerOptions = append(providerOptions, sdktrace.WithResource(res))
	if options.OTLPHTTPEndpoint != "" {
		exporter, exportErr := newOTLPHTTPExporter(options.Identity, options.OTLPHTTPEndpoint, options.HTTPTimeout, r.addDropped)
		if exportErr != nil {
			return nil, errors.Join(ErrInvalidOption, exportErr)
		}
		processor := newBoundedSpanProcessor(exporter, options.QueueCapacity, r.addDropped)
		r.spanProcessor = processor
		providerOptions = append(providerOptions, sdktrace.WithSpanProcessor(processor))
	}
	r.tracerProvider = sdktrace.NewTracerProvider(providerOptions...)
	go r.eventWorker()
	return r, nil
}

func validIdentity(identity Identity) bool {
	for _, value := range []string{identity.ClusterUID, identity.NodeUID, identity.Component, identity.Environment} {
		if value == "" || len(value) > maxIdentityBytes || !utf8.ValidString(value) {
			return false
		}
	}
	return true
}

// RegisterScope 预留scope序列预算；超限的新scope不进入metrics或事件队列。
func (r *Recorder) RegisterScope(queueUID, partitionUID string) bool {
	if r == nil || r.closed.Load() || !validScope(queueUID, partitionUID) {
		return false
	}
	r.stateMu.Lock()
	defer r.stateMu.Unlock()
	return r.metrics.registerScope(scopeKey{queueUID: queueUID, partitionUID: partitionUID})
}

// Record 非阻塞地记录受限事件；false表示拒绝、关闭或异步队列已满。
func (r *Recorder) Record(event Event) bool {
	if r == nil || r.closed.Load() || !validEvent(event) {
		if r != nil {
			r.addDropped("event")
		}
		return false
	}
	r.stateMu.RLock()
	defer r.stateMu.RUnlock()
	if r.closed.Load() || event.QueueUID != "" && !r.metrics.hasScope(scopeKey{queueUID: event.QueueUID, partitionUID: event.PartitionUID}) {
		r.addDropped("event")
		return false
	}
	select {
	case r.events <- eventEnvelope{Event: event}:
		return true
	default:
		r.addDropped("event")
		return false
	}
}

// RecordClaimRequestResult 计入预建的节点级计数器，无需进入异步事件队列。
func (r *Recorder) RecordClaimRequestResult(result string) {
	r.RecordClaimRequest(result, -1, "")
}

// RecordClaimRequest 计入请求结果、延迟和固定限流原因。
func (r *Recorder) RecordClaimRequest(result string, duration time.Duration, limitReason string) {
	if r == nil || r.metrics == nil || r.closed.Load() {
		return
	}
	counter := r.metrics.claimRequestCounts[result]
	if counter == nil {
		return
	}
	counter.Inc()
	if r.metrics.claimLatency == nil || duration < 0 {
		return
	}
	if result == "resource_exhausted" {
		limit := r.metrics.claimLimitCounts[limitReason]
		if limit == nil {
			limit = r.metrics.claimLimitCounts["other"]
		}
		limit.Inc()
	}
	switch result {
	case "delivered", "empty", "resource_exhausted":
	default:
		result = "other"
	}
	r.metrics.claimLatency.WithLabelValues(result).Observe(duration.Seconds())
}

// RecordClaimRejectActive 记录一次字节预算领取拒绝时刻的活动字节占用。
func (r *Recorder) RecordClaimRejectActive(activeBytes float64) {
	if r == nil || r.metrics == nil || r.metrics.claimRejectActive == nil || r.closed.Load() || activeBytes <= 0 {
		return
	}
	r.metrics.claimRejectActive.Observe(activeBytes)
}

// RecordMetaTopologyRead 记录一次完整的拓扑查询及其中实际发出的重试次数。
func (r *Recorder) RecordMetaTopologyRead(duration time.Duration, retries int) {
	if r == nil || r.metrics == nil || r.metrics.metaTopologyRead == nil || r.closed.Load() || duration < 0 || retries < 0 {
		return
	}
	r.metrics.metaTopologyRead.Observe(duration.Seconds())
	r.metrics.metaTopologyRetry.Add(float64(retries))
}

// UpdateSnapshot 先校验整个快照和scope预算，再原子替换可见快照。
func (r *Recorder) UpdateSnapshot(snapshot Snapshot) error {
	if r == nil || r.closed.Load() {
		return ErrInvalidOption
	}
	r.stateMu.RLock()
	defer r.stateMu.RUnlock()
	if r.closed.Load() {
		return ErrInvalidOption
	}
	return r.metrics.updateSnapshot(snapshot)
}

func (r *Recorder) Tracer() trace.Tracer {
	if r == nil || r.tracerProvider == nil {
		return trace.NewNoopTracerProvider().Tracer("rivetmq")
	}
	return r.tracerProvider.Tracer("rivetmq")
}

// TracerProvider返回Recorder持有的有界TracerProvider，供公共服务层继续传播入站context。
func (r *Recorder) TracerProvider() trace.TracerProvider {
	if r == nil || r.tracerProvider == nil {
		return trace.NewNoopTracerProvider()
	}
	return r.tracerProvider
}

func (r *Recorder) MetricsHandler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if r == nil || r.registry == nil {
			http.NotFound(w, req)
			return
		}
		if req.Method != http.MethodGet {
			w.Header().Set("Allow", http.MethodGet)
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		families, err := r.registry.Gather()
		if err != nil {
			http.Error(w, "metrics unavailable", http.StatusInternalServerError)
			return
		}
		var body boundedMetricsBuffer
		body.limit = maxMetricsResponseBytes
		encoder := expfmt.NewEncoder(&body, expfmt.NewFormat(expfmt.TypeTextPlain))
		for _, family := range families {
			if err = encoder.Encode(family); err != nil {
				http.Error(w, "metrics unavailable", http.StatusInternalServerError)
				return
			}
		}
		w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(body.Bytes())
	})
}

// ScopeLimit 返回配置预算下可登记的分区scope数量。
func (r *Recorder) ScopeLimit() int {
	if r == nil || r.metrics == nil {
		return 0
	}
	return r.metrics.maxScopes
}

type boundedMetricsBuffer struct {
	bytes.Buffer
	limit int
}

func (b *boundedMetricsBuffer) Write(p []byte) (int, error) {
	if len(p) > b.limit-b.Len() {
		return 0, errors.New("metrics response exceeds limit")
	}
	return b.Buffer.Write(p)
}

// Close 停止接纳并在调用方deadline内等待原worker；超时后可再次调用继续join。
func (r *Recorder) Close(ctx context.Context) error {
	if r == nil {
		return nil
	}
	if ctx == nil {
		return ErrInvalidOption
	}
	r.closeOnce.Do(func() {
		r.stateMu.Lock()
		r.closed.Store(true)
		close(r.stop)
		r.stateMu.Unlock()
	})
	if r.tracerProvider != nil {
		var err error
		if !r.traceShutdown.Load() {
			err = r.tracerProvider.Shutdown(ctx)
			r.traceShutdown.Store(true)
		} else if r.spanProcessor != nil {
			err = r.spanProcessor.Shutdown(ctx)
		}
		if err != nil {
			return err
		}
	}
	select {
	case <-r.done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (r *Recorder) eventWorker() {
	defer close(r.done)
	for {
		select {
		case envelope := <-r.events:
			r.processEvent(envelope.Event)
		case <-r.stop:
			for {
				select {
				case envelope := <-r.events:
					r.processEvent(envelope.Event)
				default:
					return
				}
			}
		}
	}
}

func (r *Recorder) processEvent(event Event) {
	r.metrics.observeEvent(event)
	if r.options.Writer == nil {
		return
	}
	if event.Signal == SignalStorageStage && event.Duration < slowStorageStageLog {
		return
	}
	line, err := json.Marshal(struct {
		Timestamp     string          `json:"timestamp"`
		Cluster       string          `json:"cluster_uid"`
		Node          string          `json:"node_uid"`
		Component     string          `json:"component"`
		Environment   string          `json:"environment"`
		Queue         string          `json:"queue_uid,omitempty"`
		Partition     string          `json:"partition_uid,omitempty"`
		Position      Position        `json:"position"`
		Term          uint64          `json:"term"`
		Operation     Operation       `json:"operation"`
		Code          ResultCode      `json:"result"`
		DurationNS    int64           `json:"duration_ns"`
		Signal        Signal          `json:"signal"`
		Stage         StorageStage    `json:"stage,omitempty"`
		DeliveryCount uint32          `json:"delivery_count,omitempty"`
		LateACK       LateACKResult   `json:"late_ack,omitempty"`
		Admission     AdmissionReason `json:"admission_reason,omitempty"`
		Failure       StorageFailure  `json:"storage_failure,omitempty"`
	}{time.Now().UTC().Format(time.RFC3339Nano), r.options.Identity.ClusterUID, r.options.Identity.NodeUID, r.options.Identity.Component, r.options.Identity.Environment, event.QueueUID, event.PartitionUID, event.Position, event.Term, event.Operation, event.Code, int64(event.Duration), event.Signal, event.Stage, event.DeliveryCount, event.LateACK, event.Admission, event.Failure})
	if err != nil || len(line)+1 > maxEventBytes {
		r.addDropped("log")
		return
	}
	line = append(line, '\n')
	func() {
		defer func() {
			if recover() != nil {
				r.addDropped("log")
			}
		}()
		n, writeErr := r.options.Writer.Write(line)
		if writeErr != nil || n != len(line) {
			r.addDropped("log")
		}
	}()
}

func (r *Recorder) addDropped(signal string) {
	if r != nil && r.metrics != nil {
		r.metrics.dropped.WithLabelValues(signal).Inc()
	}
}

func validScope(queueUID, partitionUID string) bool {
	return validString(queueUID, maxEventStringBytes) && validString(partitionUID, maxEventStringBytes)
}

func validString(value string, max int) bool {
	return value != "" && len(value) <= max && utf8.ValidString(value)
}

func validEvent(event Event) bool {
	if (event.QueueUID == "") != (event.PartitionUID == "") || event.QueueUID != "" && !validScope(event.QueueUID, event.PartitionUID) || event.Duration < 0 || event.Duration > time.Hour {
		return false
	}
	if !validOperation(event.Operation) || !validResult(event.Code) {
		return false
	}
	switch event.Signal {
	case "", SignalOperation:
		return event.Stage == "" && event.DeliveryCount == 0 && event.LateACK == "" && event.Admission == "" && event.Failure == ""
	case SignalStorageStage:
		return validStorageStage(event.Stage) && event.DeliveryCount == 0 && event.LateACK == "" && event.Admission == "" && event.Failure == ""
	case SignalDeliveryCount:
		return event.DeliveryCount > 0 && event.Stage == "" && event.LateACK == "" && event.Admission == "" && event.Failure == ""
	case SignalLeaseExpired:
		return event.Stage == "" && event.DeliveryCount == 0 && event.LateACK == "" && event.Admission == "" && event.Failure == ""
	case SignalLateACK:
		return (event.LateACK == LateACKAccepted && event.Code == ResultApplied || event.LateACK == LateACKRejected && event.Code == ResultRejected) && event.Stage == "" && event.DeliveryCount == 0 && event.Admission == "" && event.Failure == ""
	case SignalAdmission:
		return validAdmissionReason(event.Admission) && event.Stage == "" && event.DeliveryCount == 0 && event.LateACK == "" && event.Failure == ""
	case SignalStorageFailure:
		return validStorageFailure(event.Failure) && event.Stage == "" && event.DeliveryCount == 0 && event.LateACK == "" && event.Admission == ""
	default:
		return false
	}
}

func validStorageStage(stage StorageStage) bool {
	return stage == StageWALSync || stage == StageBodyAppend || stage == StageDBTransaction
}

func validAdmissionReason(reason AdmissionReason) bool {
	switch reason {
	case AdmissionPendingEntries, AdmissionPendingBytes, AdmissionApplyLagSoft, AdmissionApplyLagHard, AdmissionNodePublish:
		return true
	default:
		return false
	}
}

func validStorageFailure(failure StorageFailure) bool {
	switch failure {
	case FailureBodyRead, FailureBodyMissing, FailureBodyWrite, FailureBodyCorrupt, FailureBodyReference, FailureWALSync, FailureDBTransaction, FailureSnapshotTransfer, FailureSnapshotInstall:
		return true
	default:
		return false
	}
}

func ExtractMessageSpanContext(ctx context.Context, traceparent, tracestate string) (trace.SpanContext, bool) {
	if ctx == nil || !validTraceParentHeader(traceparent) || len(tracestate) > 512 || !utf8.ValidString(tracestate) {
		return trace.SpanContext{}, false
	}
	if tracestate != "" {
		state, err := trace.ParseTraceState(tracestate)
		if err != nil || state.Len() > 32 {
			return trace.SpanContext{}, false
		}
	}
	carrier := propagation.MapCarrier{"traceparent": traceparent}
	if tracestate != "" {
		carrier.Set("tracestate", tracestate)
	}
	parsed := propagation.TraceContext{}.Extract(ctx, carrier)
	sc := trace.SpanContextFromContext(parsed)
	return sc, sc.IsValid()
}

func ConsumerLink(sc trace.SpanContext) (trace.Link, bool) {
	if !sc.IsValid() {
		return trace.Link{}, false
	}
	return trace.Link{SpanContext: sc}, true
}

func validTraceParentHeader(value string) bool {
	if len(value) != 55 || value[:3] != "00-" || value[35] != '-' || value[52] != '-' {
		return false
	}
	for i := range value {
		if i == 2 || i == 35 || i == 52 {
			continue
		}
		c := value[i]
		if !(c >= '0' && c <= '9' || c >= 'a' && c <= 'f') {
			return false
		}
	}
	if value[3:35] == "00000000000000000000000000000000" || value[36:52] == "0000000000000000" {
		return false
	}
	return true
}

func validOperation(operation Operation) bool {
	switch operation {
	case OperationPublish, OperationClaim, OperationRenew, OperationACK, OperationNACK, OperationExpire, OperationRedrive, OperationSettlement, OperationQuery, OperationRaftApply, OperationSnapshot, OperationRepair, OperationAdmission:
		return true
	default:
		return false
	}
}

func validResult(code ResultCode) bool {
	switch code {
	case ResultApplied, ResultRejected, ResultUnknown, ResultFailed, ResultAccepted, ResultNotLeader, ResultNodeOverloaded, ResultApplyBackpressure, ResultTooManyWaiters, ResultRateLimited:
		return true
	default:
		return false
	}
}
