package telemetry

import (
	"errors"
	"math"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

const (
	// 已含节点级领取请求计数的固定结果序列。
	metricBaseSeriesBudget  = 382
	metricScopeSeriesBudget = 30
	minSeriesLimit          = metricBaseSeriesBudget + metricScopeSeriesBudget
	extendedSeriesBudget    = (len(claimLatencyResults)+1)*(len(publicRequestBuckets)+3) + len(claimLimitReasons) + 2 + len(claimRejectActiveBuckets) + 3
)

var (
	ErrSnapshotInvalid   = errors.New("telemetry snapshot无效")
	operationValues      = []string{"publish", "claim", "renew", "ack", "nack", "expire", "redrive", "settlement", "query", "raft_apply", "snapshot", "repair", "admission"}
	resultValues         = []string{"applied", "rejected", "unknown", "failed", "accepted", "not_leader", "node_overloaded", "apply_backpressure", "too_many_waiters", "rate_limited"}
	claimRequestResults  = [...]string{"delivered", "empty", "resource_exhausted", "deadline_exceeded", "canceled", "not_leader", "unavailable", "unknown", "internal", "rejected", "unauthenticated", "permission_denied", "invalid_argument", "response_too_small"}
	claimLatencyResults  = [...]string{"delivered", "empty", "resource_exhausted", "other"}
	claimLimitReasons    = [...]string{"listener", "metadata", "waiters", "readers", "active_bytes", "authority_bytes", "candidate_bytes", "body_bytes", "owner_capacity", "meta", "authority", "other"}
	publicRequestBuckets = [...]float64{0.005, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2, 5, 10, 30, 60}
	// 领取字节预算拒绝时刻的活动占用直方图，覆盖 1 MiB 至 64 MiB 节点预算上限。
	claimRejectActiveBuckets = [...]float64{1 << 20, 4 << 20, 8 << 20, 16 << 20, 32 << 20, 48 << 20, 56 << 20, 60 << 20, 62 << 20, 64 << 20}
	dropSignals              = []string{"event", "trace", "log", "metrics"}
	operationBuckets         = []float64{0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1}
	deliveryCountBuckets     = []float64{1, 2, 3, 5, 10}
	storageStages            = []string{"wal_sync", "body_append", "db_transaction"}
	admissionReasons         = []string{"pending_entries", "pending_bytes", "apply_lag_soft", "apply_lag_hard", "node_publish_bytes"}
	storageFailureKinds      = []string{"body_read", "body_missing", "body_write", "body_corrupt", "body_reference", "wal_sync", "db_transaction", "snapshot_transfer", "snapshot_install"}
)

type scopeKey struct {
	queueUID     string
	partitionUID string
}

type metricSnapshot struct {
	node       NodeSnapshot
	partitions []PartitionSnapshot
}

type metricSet struct {
	identity           Identity
	seriesLimit        int
	maxScopes          int
	drop               func(string)
	operations         *prometheus.CounterVec
	claimRequests      *prometheus.CounterVec
	claimRequestCounts map[string]prometheus.Counter
	claimLatency       *prometheus.HistogramVec
	claimLimited       *prometheus.CounterVec
	claimLimitCounts   map[string]prometheus.Counter
	claimRejectActive  prometheus.Histogram
	claimPeakBytesDesc *prometheus.Desc
	metaTopologyRead   prometheus.Histogram
	metaTopologyRetry  prometheus.Counter
	latency            *prometheus.HistogramVec
	dropped            *prometheus.CounterVec
	deliveryCount      prometheus.Histogram
	storageStage       *prometheus.HistogramVec
	leaseExpired       prometheus.Counter
	lateACK            *prometheus.CounterVec
	admissionRejected  *prometheus.CounterVec
	storageFailures    *prometheus.CounterVec

	raftLeaderDesc                 *prometheus.Desc
	raftTermDesc                   *prometheus.Desc
	raftLocalElectionsDesc         *prometheus.Desc
	raftQuorumConfirmedDesc        *prometheus.Desc
	raftIndexDesc                  *prometheus.Desc
	partitionRaftIndexDesc         *prometheus.Desc
	partitionLocalElectionsDesc    *prometheus.Desc
	partitionQuorumConfirmedDesc   *prometheus.Desc
	resourceBlockedDesc            *prometheus.Desc
	pendingDesc                    *prometheus.Desc
	pendingBytesDesc               *prometheus.Desc
	inflightBytesDesc              *prometheus.Desc
	claimWaitersDesc               *prometheus.Desc
	querySlotsDesc                 *prometheus.Desc
	snapshotTransfersDesc          *prometheus.Desc
	applyLagEntriesDesc            *prometheus.Desc
	applyLagBytesDesc              *prometheus.Desc
	diskFreeBytesDesc              *prometheus.Desc
	storageBytesDesc               *prometheus.Desc
	partitionStorageBytesDesc      *prometheus.Desc
	queueTasksDesc                 *prometheus.Desc
	queueOldestAgeDesc             *prometheus.Desc
	partitionLeaderDesc            *prometheus.Desc
	partitionReadyDesc             *prometheus.Desc
	partitionPendingDesc           *prometheus.Desc
	partitionPendingBytesDesc      *prometheus.Desc
	partitionWaitersDesc           *prometheus.Desc
	partitionLagEntriesDesc        *prometheus.Desc
	partitionLagBytesDesc          *prometheus.Desc
	partitionSnapshotTransfersDesc *prometheus.Desc

	scopeMu sync.RWMutex
	scopes  map[scopeKey]struct{}
	current atomic.Pointer[metricSnapshot]
}

func newMetricSet(identity Identity, seriesLimit int, drop func(string)) *metricSet {
	constLabels := prometheus.Labels{"cluster_uid": identity.ClusterUID, "node_uid": identity.NodeUID, "component": identity.Component, "environment": identity.Environment}
	baseBudget := metricBaseSeriesBudget
	// 旧的极小预算仍能启动并保留已有序列，容量足够时预留整组新增节点指标。
	extended := seriesLimit >= minSeriesLimit+extendedSeriesBudget
	if extended {
		baseBudget += extendedSeriesBudget
	}
	m := &metricSet{
		identity:           identity,
		seriesLimit:        seriesLimit,
		maxScopes:          (seriesLimit - baseBudget) / metricScopeSeriesBudget,
		drop:               drop,
		scopes:             make(map[scopeKey]struct{}),
		operations:         prometheus.NewCounterVec(prometheus.CounterOpts{Name: "rivetmq_operation_total", Help: "操作完成数，result为固定业务结果码。", ConstLabels: constLabels}, []string{"operation", "result"}),
		claimRequests:      prometheus.NewCounterVec(prometheus.CounterOpts{Name: "rivetmq_claim_requests_total", Help: "公开 Claim RPC 按最终结果统计的请求数，每次调用只计一次。", ConstLabels: constLabels}, []string{"result"}),
		claimRequestCounts: make(map[string]prometheus.Counter, len(claimRequestResults)),
		latency:            prometheus.NewHistogramVec(prometheus.HistogramOpts{Name: "rivetmq_operation_duration_seconds", Help: "操作完成耗时。", Buckets: operationBuckets, ConstLabels: constLabels}, []string{"operation"}),
		dropped:            prometheus.NewCounterVec(prometheus.CounterOpts{Name: "rivetmq_telemetry_dropped_total", Help: "因遥测预算、writer或exporter错误丢弃的遥测事件。", ConstLabels: constLabels}, []string{"signal"}),
		deliveryCount:      prometheus.NewHistogram(prometheus.HistogramOpts{Name: "rivetmq_delivery_count", Help: "真实Claim成功交付时的delivery count分布。", Buckets: deliveryCountBuckets, ConstLabels: constLabels}),
		storageStage:       prometheus.NewHistogramVec(prometheus.HistogramOpts{Name: "rivetmq_storage_stage_duration_seconds", Help: "独立存储I/O阶段耗时，不计入操作次数。", Buckets: operationBuckets, ConstLabels: constLabels}, []string{"stage"}),
		leaseExpired:       prometheus.NewCounter(prometheus.CounterOpts{Name: "rivetmq_lease_expired_total", Help: "实际Expire状态机应用次数。", ConstLabels: constLabels}),
		lateACK:            prometheus.NewCounterVec(prometheus.CounterOpts{Name: "rivetmq_late_ack_total", Help: "匹配已保存late-ACK token的实际接受或拒绝次数。", ConstLabels: constLabels}, []string{"result"}),
		admissionRejected:  prometheus.NewCounterVec(prometheus.CounterOpts{Name: "rivetmq_admission_rejected_total", Help: "按固定原因统计的准入拒绝次数。", ConstLabels: constLabels}, []string{"reason"}),
		storageFailures:    prometheus.NewCounterVec(prometheus.CounterOpts{Name: "rivetmq_storage_failure_total", Help: "按实际检测点统计的存储失败。", ConstLabels: constLabels}, []string{"kind"}),
	}
	if extended {
		m.claimLatency = prometheus.NewHistogramVec(prometheus.HistogramOpts{Name: "rivetmq_claim_request_duration_seconds", Help: "公开 Claim RPC 耗时，按固定结果类别分组。", Buckets: publicRequestBuckets[:], ConstLabels: constLabels}, []string{"result"})
		m.claimLimited = prometheus.NewCounterVec(prometheus.CounterOpts{Name: "rivetmq_claim_limited_total", Help: "公开 Claim RPC 按原因统计的限流次数。", ConstLabels: constLabels}, []string{"reason"})
		m.claimPeakBytesDesc = prometheus.NewDesc("rivetmq_claim_active_bytes_peak", "节点启动以来领取共享预算的最高预留字节数。", nil, constLabels)
		m.claimRejectActive = prometheus.NewHistogram(prometheus.HistogramOpts{Name: "rivetmq_claim_reject_active_bytes", Help: "领取字节预算拒绝时刻的活动预留字节占用分布。", Buckets: claimRejectActiveBuckets[:], ConstLabels: constLabels})
		m.metaTopologyRead = prometheus.NewHistogram(prometheus.HistogramOpts{Name: "rivetmq_meta_topology_read_duration_seconds", Help: "公开请求读取 Meta 拓扑的总耗时，包含退避与重试。", Buckets: publicRequestBuckets[:], ConstLabels: constLabels})
		m.metaTopologyRetry = prometheus.NewCounter(prometheus.CounterOpts{Name: "rivetmq_meta_topology_read_retries_total", Help: "公开请求实际发出的 Meta 拓扑读取重试次数。", ConstLabels: constLabels})
		for _, result := range claimLatencyResults {
			m.claimLatency.WithLabelValues(result)
		}
		m.claimLimitCounts = make(map[string]prometheus.Counter, len(claimLimitReasons))
		for _, reason := range claimLimitReasons {
			m.claimLimitCounts[reason] = m.claimLimited.WithLabelValues(reason)
		}
	}
	labels := []string{"queue_uid", "partition_uid"}
	m.raftLeaderDesc = prometheus.NewDesc("rivetmq_raft_leader", "本副本是否为Raft Leader。", nil, constLabels)
	m.raftTermDesc = prometheus.NewDesc("rivetmq_raft_term", "当前观察到的Raft term。", nil, constLabels)
	m.raftLocalElectionsDesc = prometheus.NewDesc("rivetmq_raft_local_elections_total", "本进程成功持久化新任期自投票的累计次数。", nil, constLabels)
	m.raftQuorumConfirmedDesc = prometheus.NewDesc("rivetmq_raft_quorum_confirmed", "最近一次未过期ReadIndex事实确认的quorum状态。", nil, constLabels)
	m.raftIndexDesc = prometheus.NewDesc("rivetmq_raft_index", "Raft关键索引位置。", []string{"position"}, constLabels)
	m.partitionRaftIndexDesc = prometheus.NewDesc("rivetmq_partition_raft_index", "分区Raft关键索引位置。", append(labels, "position"), constLabels)
	m.partitionLocalElectionsDesc = prometheus.NewDesc("rivetmq_partition_raft_local_elections_total", "本进程成功持久化分区新任期自投票的累计次数。", labels, constLabels)
	m.partitionQuorumConfirmedDesc = prometheus.NewDesc("rivetmq_partition_raft_quorum_confirmed", "最近一次未过期ReadIndex事实确认的分区quorum状态。", labels, constLabels)
	m.resourceBlockedDesc = prometheus.NewDesc("rivetmq_resource_blocked", "运行是否因本地资源状态被阻塞。", nil, constLabels)
	m.pendingDesc = prometheus.NewDesc("rivetmq_pending_proposals", "当前待完成proposal数。", nil, constLabels)
	m.pendingBytesDesc = prometheus.NewDesc("rivetmq_pending_bytes", "当前待完成proposal帧字节数。", nil, constLabels)
	m.inflightBytesDesc = prometheus.NewDesc("rivetmq_inflight_bytes", "按预算种类统计的在途字节数。", []string{"kind"}, constLabels)
	m.claimWaitersDesc = prometheus.NewDesc("rivetmq_claim_waiters", "Claim等待者数量。", nil, constLabels)
	m.querySlotsDesc = prometheus.NewDesc("rivetmq_query_slots", "占用的Data查询槽数。", nil, constLabels)
	m.snapshotTransfersDesc = prometheus.NewDesc("rivetmq_snapshot_transfers", "当前快照工作并发数。", nil, constLabels)
	m.applyLagEntriesDesc = prometheus.NewDesc("rivetmq_apply_lag_entries", "commit与applied之间的entry差。", nil, constLabels)
	m.applyLagBytesDesc = prometheus.NewDesc("rivetmq_apply_lag_bytes", "commit与applied之间真实pending entry字节数。", nil, constLabels)
	m.diskFreeBytesDesc = prometheus.NewDesc("rivetmq_disk_free_bytes", "本机数据盘可用字节数。", nil, constLabels)
	m.storageBytesDesc = prometheus.NewDesc("rivetmq_storage_bytes", "本地存储分类估计字节数。", []string{"kind"}, constLabels)
	m.partitionStorageBytesDesc = prometheus.NewDesc("rivetmq_partition_storage_bytes", "分区本地存储分类估计字节数。", append(labels, "kind"), constLabels)
	m.queueTasksDesc = prometheus.NewDesc("rivetmq_queue_tasks", "当前派生状态中的任务数量。", append(labels, "state"), constLabels)
	m.queueOldestAgeDesc = prometheus.NewDesc("rivetmq_queue_oldest_age_seconds", "按任务状态统计的最老任务年龄。", append(labels, "state"), constLabels)
	m.partitionLeaderDesc = prometheus.NewDesc("rivetmq_partition_leader", "分区副本是否为Leader。", labels, constLabels)
	m.partitionReadyDesc = prometheus.NewDesc("rivetmq_partition_ready", "分区副本是否Ready。", labels, constLabels)
	m.partitionPendingDesc = prometheus.NewDesc("rivetmq_partition_pending_proposals", "分区待完成proposal数。", labels, constLabels)
	m.partitionPendingBytesDesc = prometheus.NewDesc("rivetmq_partition_pending_bytes", "分区待完成完整帧字节数。", labels, constLabels)
	m.partitionWaitersDesc = prometheus.NewDesc("rivetmq_partition_waiters", "分区Claim等待者数量。", labels, constLabels)
	m.partitionLagEntriesDesc = prometheus.NewDesc("rivetmq_partition_apply_lag_entries", "分区commit与applied之间的entry差。", labels, constLabels)
	m.partitionLagBytesDesc = prometheus.NewDesc("rivetmq_partition_apply_lag_bytes", "分区commit与applied之间真实pending entry字节数。", labels, constLabels)
	m.partitionSnapshotTransfersDesc = prometheus.NewDesc("rivetmq_partition_snapshot_transfers", "分区快照工作并发数。", labels, constLabels)
	for _, stage := range storageStages {
		m.storageStage.WithLabelValues(stage)
	}
	for _, result := range claimRequestResults {
		m.claimRequestCounts[result] = m.claimRequests.WithLabelValues(result)
	}
	m.lateACK.WithLabelValues("accepted")
	m.lateACK.WithLabelValues("rejected")
	for _, reason := range admissionReasons {
		m.admissionRejected.WithLabelValues(reason)
	}
	for _, failure := range storageFailureKinds {
		m.storageFailures.WithLabelValues(failure)
	}
	m.current.Store(&metricSnapshot{})
	return m
}

func (m *metricSet) register(registry *prometheus.Registry) error {
	collectors := []prometheus.Collector{m.operations, m.claimRequests, m.latency, m.dropped, m.deliveryCount, m.storageStage, m.leaseExpired, m.lateACK, m.admissionRejected, m.storageFailures}
	if m.claimLatency != nil {
		collectors = append(collectors, m.claimLatency, m.claimLimited, m.claimRejectActive, m.metaTopologyRead, m.metaTopologyRetry)
	}
	for _, collector := range collectors {
		if err := registry.Register(collector); err != nil {
			return err
		}
	}
	return registry.Register(m)
}

func (m *metricSet) Describe(ch chan<- *prometheus.Desc) {
	if m.claimPeakBytesDesc != nil {
		ch <- m.claimPeakBytesDesc
	}
	for _, desc := range []*prometheus.Desc{
		m.raftLeaderDesc, m.raftTermDesc, m.raftLocalElectionsDesc, m.raftQuorumConfirmedDesc,
		m.raftIndexDesc, m.partitionRaftIndexDesc, m.partitionLocalElectionsDesc, m.partitionQuorumConfirmedDesc, m.resourceBlockedDesc,
		m.pendingDesc, m.pendingBytesDesc, m.inflightBytesDesc, m.claimWaitersDesc,
		m.querySlotsDesc, m.snapshotTransfersDesc, m.applyLagEntriesDesc,
		m.applyLagBytesDesc, m.diskFreeBytesDesc, m.storageBytesDesc, m.partitionStorageBytesDesc,
		m.queueTasksDesc, m.queueOldestAgeDesc, m.partitionLeaderDesc,
		m.partitionReadyDesc, m.partitionPendingDesc, m.partitionPendingBytesDesc,
		m.partitionWaitersDesc, m.partitionLagEntriesDesc, m.partitionLagBytesDesc,
		m.partitionSnapshotTransfersDesc,
	} {
		ch <- desc
	}
}

func (m *metricSet) Collect(ch chan<- prometheus.Metric) {
	snapshot := m.current.Load()
	if snapshot == nil {
		return
	}
	constant := func(desc *prometheus.Desc, value float64, labels ...string) {
		metric, err := prometheus.NewConstMetric(desc, prometheus.GaugeValue, value, labels...)
		if err == nil {
			ch <- metric
		}
	}
	n := snapshot.node
	now := time.Now()
	constant(m.raftLeaderDesc, boolFloat(n.Leader))
	constant(m.raftTermDesc, float64(n.Term))
	if m.claimPeakBytesDesc != nil {
		constant(m.claimPeakBytesDesc, float64(n.ClaimPeakBytes))
	}
	ch <- prometheus.MustNewConstMetric(m.raftLocalElectionsDesc, prometheus.CounterValue, float64(n.LocalElections))
	if n.QuorumKnown && freshQuorum(n.QuorumExpiresAt, now) {
		constant(m.raftQuorumConfirmedDesc, 1)
	}
	constant(m.resourceBlockedDesc, boolFloat(n.ResourceBlocked))
	constant(m.pendingDesc, float64(n.PendingProposals))
	constant(m.pendingBytesDesc, float64(n.PendingBytes))
	constant(m.claimWaitersDesc, float64(n.ClaimWaiters))
	constant(m.querySlotsDesc, float64(n.QuerySlots))
	constant(m.snapshotTransfersDesc, float64(n.SnapshotTransfers))
	constant(m.applyLagEntriesDesc, float64(n.ApplyLagEntries))
	constant(m.applyLagBytesDesc, float64(n.ApplyLagBytes))
	for label, value := range map[string]uint64{
		"commit": n.Commit, "applied": n.Applied, "persisted": n.Persisted, "snapshot": n.SnapshotIndex,
	} {
		constant(m.raftIndexDesc, float64(value), label)
	}
	for label, value := range map[string]uint64{
		"publish": n.InflightPublishBytes, "claim": n.ClaimActiveBytes,
		"query": n.QueryBytes, "pending": n.PendingBytes, "apply_lag": n.ApplyLagBytes,
	} {
		constant(m.inflightBytesDesc, float64(value), label)
	}
	if n.DiskFreeKnown && freshOptional(n.DiskFreeExpiresAt, now) {
		constant(m.diskFreeBytesDesc, float64(n.DiskFreeBytes))
	}
	collectStorageMetrics(now, n.StorageExpiresAt, n.StorageBytesKnown,
		[]storageMetricValue{
			{kind: "wal", value: n.WALBytes, known: n.WALBytesKnown, legacy: true},
			{kind: "active_state", value: n.StateBytes, known: n.StateBytesKnown},
			{kind: "live_body", value: n.LiveBodyBytes, known: n.LiveBodyBytesKnown, legacy: true},
			{kind: "snapshot", value: n.SnapshotBytes, known: n.SnapshotBytesKnown, legacy: true},
			{kind: "referenced_body", value: n.ReferencedBodyBytes, known: n.ReferencedBodyBytesKnown},
			{kind: "reclaimable", value: n.ReclaimableBytes, known: n.ReclaimableBytesKnown, legacy: true},
		}, func(kind string, value float64) { constant(m.storageBytesDesc, value, kind) })
	parts := append([]PartitionSnapshot(nil), snapshot.partitions...)
	sort.Slice(parts, func(i, j int) bool {
		if parts[i].QueueUID == parts[j].QueueUID {
			return parts[i].PartitionUID < parts[j].PartitionUID
		}
		return parts[i].QueueUID < parts[j].QueueUID
	})
	for _, part := range parts {
		labels := []string{part.QueueUID, part.PartitionUID}
		constant(m.partitionLeaderDesc, boolFloat(part.Leader), labels...)
		constant(m.partitionReadyDesc, boolFloat(part.Ready), labels...)
		constant(m.partitionPendingDesc, float64(part.PendingProposals), labels...)
		constant(m.partitionPendingBytesDesc, float64(part.PendingBytes), labels...)
		constant(m.partitionWaitersDesc, float64(part.Waiters), labels...)
		constant(m.partitionLagEntriesDesc, float64(part.ApplyLagEntries), labels...)
		constant(m.partitionLagBytesDesc, float64(part.ApplyLagBytes), labels...)
		constant(m.partitionSnapshotTransfersDesc, float64(part.SnapshotTransfers), labels...)
		ch <- prometheus.MustNewConstMetric(m.partitionLocalElectionsDesc, prometheus.CounterValue, float64(part.LocalElections), labels...)
		if part.QuorumKnown && freshQuorum(part.QuorumExpiresAt, now) {
			constant(m.partitionQuorumConfirmedDesc, 1, labels...)
		}
		for label, value := range map[string]uint64{
			"commit": part.Commit, "applied": part.Applied, "persisted": part.Persisted, "snapshot": part.SnapshotIndex,
		} {
			constant(m.partitionRaftIndexDesc, float64(value), append(labels, label)...)
		}
		if part.TaskCountsKnown && freshOptional(part.TaskCountsExpiresAt, now) {
			for state, count := range map[string]uint64{
				"available": part.Available, "leased": part.Leased, "retry_pending": part.RetryPending,
				"dlq": part.DLQ, "completed": part.Completed, "discarded": part.Discarded,
			} {
				constant(m.queueTasksDesc, float64(count), append(labels, state)...)
			}
		}
		if part.OldestAgeKnown && freshOptional(part.TaskCountsExpiresAt, now) {
			for state, age := range map[string]float64{
				"available": part.OldestAvailableSeconds, "leased": part.OldestLeasedSeconds, "retry_pending": part.OldestRetrySeconds,
			} {
				constant(m.queueOldestAgeDesc, age, append(labels, state)...)
			}
		} else if part.OldestAvailableAgeKnown && freshOptional(part.TaskCountsExpiresAt, now) {
			constant(m.queueOldestAgeDesc, part.OldestAvailableSeconds, append(labels, "available")...)
		}
		collectStorageMetrics(now, part.StorageExpiresAt, part.StorageBytesKnown,
			[]storageMetricValue{
				{kind: "wal", value: part.WALBytes, known: part.WALBytesKnown, legacy: true},
				{kind: "active_state", value: part.StateBytes, known: part.StateBytesKnown},
				{kind: "live_body", value: part.LiveBodyBytes, known: part.LiveBodyBytesKnown, legacy: true},
				{kind: "snapshot", value: part.SnapshotBytes, known: part.SnapshotBytesKnown, legacy: true},
				{kind: "referenced_body", value: part.ReferencedBodyBytes, known: part.ReferencedBodyBytesKnown},
				{kind: "reclaimable", value: part.ReclaimableBytes, known: part.ReclaimableBytesKnown, legacy: true},
			}, func(kind string, value float64) {
				constant(m.partitionStorageBytesDesc, value, append(labels, kind)...)
			})
	}
}

type storageMetricValue struct {
	kind   string
	value  uint64
	known  bool
	legacy bool
}

func collectStorageMetrics(now, expiresAt time.Time, legacyKnown bool, values []storageMetricValue, emit func(string, float64)) {
	if !freshOptional(expiresAt, now) {
		return
	}
	for _, value := range values {
		if value.known || value.legacy && legacyKnown {
			emit(value.kind, float64(value.value))
		}
	}
}

func freshOptional(expiresAt, now time.Time) bool {
	return expiresAt.IsZero() || now.Before(expiresAt)
}

func freshQuorum(expiresAt, now time.Time) bool {
	return !expiresAt.IsZero() && now.Before(expiresAt)
}

func boolFloat(value bool) float64 {
	if value {
		return 1
	}
	return 0
}

func (m *metricSet) registerScope(key scopeKey) bool {
	m.scopeMu.Lock()
	defer m.scopeMu.Unlock()
	if _, exists := m.scopes[key]; exists {
		return true
	}
	if len(m.scopes) >= m.maxScopes {
		return false
	}
	m.scopes[key] = struct{}{}
	return true
}

func (m *metricSet) hasScope(key scopeKey) bool {
	m.scopeMu.RLock()
	defer m.scopeMu.RUnlock()
	_, exists := m.scopes[key]
	return exists
}

func (m *metricSet) updateSnapshot(snapshot Snapshot) error {
	if err := validateSnapshot(snapshot); err != nil {
		return err
	}
	partitions := append([]PartitionSnapshot(nil), snapshot.Partitions...)
	seen := make(map[scopeKey]struct{}, len(partitions))
	for _, part := range partitions {
		key := scopeKey{queueUID: part.QueueUID, partitionUID: part.PartitionUID}
		if _, exists := seen[key]; exists {
			return ErrSnapshotInvalid
		}
		seen[key] = struct{}{}
	}
	m.scopeMu.Lock()
	defer m.scopeMu.Unlock()
	newScopes := 0
	for key := range seen {
		if _, exists := m.scopes[key]; !exists {
			newScopes++
		}
	}
	if len(m.scopes)+newScopes > m.maxScopes {
		return ErrScopeLimit
	}
	for key := range seen {
		m.scopes[key] = struct{}{}
	}
	m.current.Store(&metricSnapshot{node: snapshot.Node, partitions: partitions})
	return nil
}

func validateSnapshot(snapshot Snapshot) error {
	if len(snapshot.Partitions) > maxSeriesLimit/metricScopeSeriesBudget {
		return ErrScopeLimit
	}
	for _, part := range snapshot.Partitions {
		if !validScope(part.QueueUID, part.PartitionUID) || !finiteNonnegative(part.OldestAvailableSeconds) || !finiteNonnegative(part.OldestLeasedSeconds) || !finiteNonnegative(part.OldestRetrySeconds) {
			return ErrSnapshotInvalid
		}
		if part.Applied > part.Commit {
			return ErrSnapshotInvalid
		}
	}
	if snapshot.Node.Applied > snapshot.Node.Commit {
		return ErrSnapshotInvalid
	}
	return nil
}

func finiteNonnegative(value float64) bool {
	return !math.IsNaN(value) && !math.IsInf(value, 0) && value >= 0
}

func (m *metricSet) observeEvent(event Event) {
	switch event.Signal {
	case "", SignalOperation:
		if !validOperation(event.Operation) || !validResult(event.Code) {
			m.drop("event")
			return
		}
		m.operations.WithLabelValues(string(event.Operation), string(event.Code)).Inc()
		m.latency.WithLabelValues(string(event.Operation)).Observe(event.Duration.Seconds())
	case SignalStorageStage:
		if validStorageStage(event.Stage) {
			m.storageStage.WithLabelValues(string(event.Stage)).Observe(event.Duration.Seconds())
		} else {
			m.drop("event")
		}
	case SignalDeliveryCount:
		if event.DeliveryCount == 0 {
			m.drop("event")
			return
		}
		m.deliveryCount.Observe(float64(event.DeliveryCount))
	case SignalLeaseExpired:
		m.leaseExpired.Inc()
	case SignalLateACK:
		if event.LateACK == LateACKAccepted || event.LateACK == LateACKRejected {
			m.lateACK.WithLabelValues(string(event.LateACK)).Inc()
		} else {
			m.drop("event")
		}
	case SignalAdmission:
		if validAdmissionReason(event.Admission) {
			m.admissionRejected.WithLabelValues(string(event.Admission)).Inc()
		} else {
			m.drop("event")
		}
	case SignalStorageFailure:
		if validStorageFailure(event.Failure) {
			m.storageFailures.WithLabelValues(string(event.Failure)).Inc()
		} else {
			m.drop("event")
		}
	default:
		m.drop("event")
	}
}
