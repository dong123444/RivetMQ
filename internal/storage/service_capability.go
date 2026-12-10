package storage

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"strings"
	"unicode/utf8"

	"github.com/dong123444/RivetMQ/internal/queue"
	"go.etcd.io/bbolt"
	"go.etcd.io/raft/v3/raftpb"
)

const (
	maxServiceCapabilityHeads     = 1024
	maxServiceCapabilityRowBytes  = 4 << 10
	maxServiceCapabilityBytes     = 4 << 20
	serviceCapabilityDigestDomain = "rivetmq.partition.service-capabilities.v1"
	// 不含文本内容：覆盖最大数字、固定字节数组、行封装及最坏checksum十进制长度。
	// 对应最大形状由测试独立编码核验，避免领域结构增长后低估。
	serviceCapabilityFixedRowBytes = 1536
)

func serviceCapabilityRowUpperBound(record queue.ServiceCapabilityRecord) uint64 {
	input := record.Input
	fields := [...]string{input.Fence.Token.ClusterUID, input.Fence.Token.MetaGroupUID, input.Fence.Token.NodeUID, input.Fence.ClaimActionID, input.GrantActionID, input.Target.ClusterUID, input.Target.MetaGroupUID, string(input.Target.QueueUID), string(input.Target.PartitionUID), string(input.Target.OwnerGroupUID)}
	bound := uint64(serviceCapabilityFixedRowBytes)
	for _, value := range fields {
		for _, r := range value {
			switch r {
			case '"', '\\', '\b', '\f', '\n', '\r', '\t':
				bound += 2
			case '<', '>', '&', '\u2028', '\u2029':
				bound += 6
			default:
				if r < 0x20 {
					bound += 6
				} else {
					bound += uint64(utf8.RuneLen(r))
				}
			}
		}
	}
	return bound
}

type ServiceCapabilitySummary struct {
	Count  uint64
	Digest [32]byte
}
type AppliedServiceCapability struct {
	Code            queue.ServiceFenceCode
	Record          *queue.ServiceCapabilityRecord
	AppliedPosition queue.Position
}

// ReadServiceCapability在同一原生只读事务返回水位、队列和指定subject的两个head。
// 调用者负责真实quorum屏障与最终释放复检；本地读取本身不证明quorum。
func (s *StateStore) ReadServiceCapability(node string) (ReplicaState, *queue.ServiceFenceRecord, *queue.ServiceCapabilityRecord, error) {
	if node == "" || len(node) > 128 || !utf8.ValidString(node) || strings.TrimSpace(node) != node {
		return ReplicaState{}, nil, nil, errors.New("观察subject无效")
	}
	if s == nil || s.db == nil {
		return ReplicaState{}, nil, nil, &Fault{Code: FaultIO, Cause: errors.New("StateStore不可用")}
	}
	if s.hook != nil {
		if err := s.hook("before_service_capability_observation"); err != nil {
			return ReplicaState{}, nil, nil, &Fault{Code: FaultIO, Cause: err}
		}
	}
	var state ReplicaState
	var fence *queue.ServiceFenceRecord
	var capability *queue.ServiceCapabilityRecord
	err := s.db.View(func(tx *bbolt.Tx) error {
		m, err := stateMeta(tx)
		if err != nil {
			return &Fault{Code: FaultCorrupt, Cause: err}
		}
		view := newTxView(tx, s.identity)
		q := view.Queue()
		if view.Err() != nil || q.Validate() != nil {
			return &Fault{Code: FaultCorrupt, Cause: errors.Join(view.Err(), q.Validate())}
		}
		fence, err = fenceInTx(tx, m, s.identity.Scope.ClusterUID, node)
		if err == nil {
			capability, err = capabilityInTx(tx, m, s.identity, node)
		}
		if err != nil || capability != nil && !capabilityHasConsistentFence(*capability, fence) {
			return &Fault{Code: FaultCorrupt, Cause: errors.Join(err, errors.New("服务能力与marker不一致"))}
		}
		state = ReplicaState{Meta: m, Queue: q}
		return nil
	})
	if err == nil && s.hook != nil {
		err = s.hook("after_service_capability_observation")
	}
	if err != nil {
		var fault *Fault
		if !errors.As(err, &fault) {
			err = &Fault{Code: FaultIO, Path: s.db.Path(), Cause: err}
		}
		return ReplicaState{}, nil, nil, err
	}
	return state, fence, capability, nil
}

// stateCommandAdmission是包内事务接缝，正式公开入口仅提供持久授权检查。
type stateCommandAdmission func(*bbolt.Tx, StateMeta, queue.CommandKind) (queue.ResultCode, error)

func rejectedServiceBatch(index uint64, count int, code queue.ResultCode) queue.BatchResult {
	result := queue.BatchResult{Items: make([]queue.Result, count)}
	for i := range result.Items {
		result.Items[i] = queue.Result{Code: code, AppliedPosition: queue.Position{Index: index, Ordinal: uint32(i)}}
	}
	return result
}

func capabilityScopeMatches(target queue.ServiceTarget, s Identity) bool {
	return target.ClusterUID == s.Scope.ClusterUID && target.QueueUID == s.Scope.QueueUID && target.PartitionUID == s.Scope.PartitionUID && target.OwnerGroupUID == s.Scope.OwnerGroupUID
}

func validateCapabilityRow(key, value []byte, meta StateMeta, identity Identity) (queue.ServiceCapabilityRecord, error) {
	if len(key) == 0 || len(key) > 128 || !utf8.Valid(key) || strings.TrimSpace(string(key)) != string(key) || len(value) == 0 || len(key)+len(value) > maxServiceCapabilityRowBytes {
		return queue.ServiceCapabilityRecord{}, errors.New("服务授权行或key预算无效")
	}
	record, err := decodeRow[queue.ServiceCapabilityRecord](value)
	if err != nil {
		return record, err
	}
	if record.Validate() != nil || !bytes.Equal(key, []byte(record.Input.Fence.Token.NodeUID)) || !capabilityScopeMatches(record.Input.Target, identity) || meta.GenesisPosition.Index == 0 || record.InstalledPosition.Index <= meta.GenesisPosition.Index || record.InstalledPosition.Index > meta.AppliedIndex {
		return record, errors.New("服务授权scope、来源或Data安装位置无效")
	}
	return record, nil
}

func scanServiceCapabilityRows(meta StateMeta, identity Identity, visit func(func([]byte, []byte) error) error, checkDigest bool) ([]queue.ServiceCapabilityRecord, ServiceCapabilitySummary, uint64, error) {
	if meta.ServiceCapabilities.Count > maxServiceCapabilityHeads {
		return nil, ServiceCapabilitySummary{}, 0, errors.New("服务授权计数超限")
	}
	h := sha256.New()
	h.Write([]byte(serviceCapabilityDigestDomain))
	h.Write([]byte{0})
	writeLength := func(v uint64) { var b [8]byte; binary.BigEndian.PutUint64(b[:], v); h.Write(b[:]) }
	writeLength(meta.ServiceCapabilities.Count)
	var total uint64
	var previous []byte
	records := make([]queue.ServiceCapabilityRecord, 0)
	err := visit(func(k, v []byte) error {
		if len(records) >= maxServiceCapabilityHeads || uint64(len(k)+len(v)) > maxServiceCapabilityBytes-total || previous != nil && bytes.Compare(previous, k) >= 0 {
			return errors.New("服务授权顺序或总预算无效")
		}
		record, err := validateCapabilityRow(k, v, meta, identity)
		if err != nil {
			return err
		}
		total += uint64(len(k) + len(v))
		writeLength(uint64(len(k)))
		h.Write(k)
		writeLength(uint64(len(v)))
		h.Write(v)
		previous = bytes.Clone(k)
		records = append(records, record)
		return nil
	})
	if err != nil {
		return nil, ServiceCapabilitySummary{}, 0, err
	}
	summary := ServiceCapabilitySummary{Count: uint64(len(records))}
	if len(records) != 0 {
		copy(summary.Digest[:], h.Sum(nil))
	}
	if summary.Count != meta.ServiceCapabilities.Count || checkDigest && summary != meta.ServiceCapabilities {
		return nil, ServiceCapabilitySummary{}, 0, errors.New("服务授权摘要或计数不匹配")
	}
	return records, summary, total, nil
}

func serviceCapabilityRowsInTx(tx *bbolt.Tx, meta StateMeta, identity Identity, checkDigest bool) ([]queue.ServiceCapabilityRecord, ServiceCapabilitySummary, uint64, error) {
	bucket := tx.Bucket([]byte(BucketServiceCapabilities))
	if bucket == nil || bucket.Sequence() != 0 {
		return nil, ServiceCapabilitySummary{}, 0, errors.New("服务授权强制桶缺失或序列无效")
	}
	records, summary, used, err := scanServiceCapabilityRows(meta, identity, func(yield func([]byte, []byte) error) error { return bucket.ForEach(yield) }, checkDigest)
	if err != nil {
		return nil, summary, used, err
	}
	for _, record := range records {
		fence, err := fenceInTx(tx, meta, identity.Scope.ClusterUID, record.Input.Fence.Token.NodeUID)
		if err != nil {
			return nil, summary, used, err
		}
		if !capabilityHasConsistentFence(record, fence) {
			return nil, summary, used, errors.New("服务能力缺少一致的身份围栏")
		}
	}
	return records, summary, used, nil
}

func capabilityHasConsistentFence(record queue.ServiceCapabilityRecord, fence *queue.ServiceFenceRecord) bool {
	if fence == nil {
		return false
	}
	old, next := record.Input.Fence, *fence
	if next.Token.ClusterUID != old.Token.ClusterUID || next.Token.MetaGroupUID != old.Token.MetaGroupUID || next.Token.NodeUID != old.Token.NodeUID || next.Token.Epoch < old.Token.Epoch {
		return false
	}
	if next.Token.Epoch > old.Token.Epoch {
		return next.ClaimPosition.Index > record.Input.GrantPosition.Index && next.InstalledPosition.Index > record.InstalledPosition.Index
	}
	return next.Token == old.Token && next.ClaimActionID == old.ClaimActionID && next.ClaimPosition == old.ClaimPosition && next.InstalledPosition.Index <= record.InstalledPosition.Index
}

// 服务热路径按Node定位校验行；完整表预算和摘要在安装/快照边界检查。
func capabilityInTx(tx *bbolt.Tx, meta StateMeta, identity Identity, node string) (*queue.ServiceCapabilityRecord, error) {
	b := tx.Bucket([]byte(BucketServiceCapabilities))
	if b == nil || b.Sequence() != 0 || meta.ServiceCapabilities.Count > maxServiceCapabilityHeads || (meta.ServiceCapabilities.Count == 0) != (meta.ServiceCapabilities.Digest == ([32]byte{})) {
		return nil, errors.New("服务授权桶或摘要头损坏")
	}
	value := b.Get([]byte(node))
	if value == nil {
		return nil, nil
	}
	if meta.ServiceCapabilities.Count == 0 {
		return nil, errors.New("空服务授权摘要仍含记录")
	}
	record, err := validateCapabilityRow([]byte(node), value, meta, identity)
	return &record, err
}

func fenceInTx(tx *bbolt.Tx, meta StateMeta, cluster, node string) (*queue.ServiceFenceRecord, error) {
	b := tx.Bucket([]byte(BucketServiceFences))
	if b == nil || b.Sequence() != 0 || meta.ServiceFences.Count > maxServiceFenceHeads || (meta.ServiceFences.Count == 0) != (meta.ServiceFences.Digest == ([32]byte{})) {
		return nil, errors.New("服务围栏桶或摘要头损坏")
	}
	v := b.Get([]byte(node))
	if v == nil {
		return nil, nil
	}
	if len(v) > maxServiceFenceValueBytes || meta.ServiceFences.Count == 0 {
		return nil, errors.New("服务围栏行或计数无效")
	}
	record, err := decodeRow[queue.ServiceFenceRecord](v)
	if err != nil {
		return nil, err
	}
	if record.Validate() != nil || record.Token.NodeUID != node || record.Token.ClusterUID != cluster || record.InstalledPosition.Index <= meta.GenesisPosition.Index || record.InstalledPosition.Index > meta.AppliedIndex {
		return nil, errors.New("服务围栏行绑定无效")
	}
	return &record, nil
}

func (s *StateStore) serviceCommandAdmission(source queue.DataExecutionSource) stateCommandAdmission {
	// 外部调用可在返回前复用其输入；闭包必须持有独立固定值。
	if source.Service != nil {
		copySource := *source.Service
		source.Service = &copySource
	}
	return func(tx *bbolt.Tx, meta StateMeta, kind queue.CommandKind) (queue.ResultCode, error) {
		if source.Validate(kind) != nil {
			return queue.CodeStaleFence, nil
		}
		if source.Service == nil {
			return queue.CodeApplied, nil
		}
		in := *source.Service
		if !membershipTargetAllows(meta, in.Target, in.Token.NodeUID) {
			return queue.CodeStaleFence, nil
		}
		if !capabilityScopeMatches(in.Target, s.identity) {
			return queue.CodeStaleFence, nil
		}
		view := newTxView(tx, s.identity)
		q := view.Queue()
		if view.Err() != nil {
			return "", &Fault{Code: FaultCorrupt, Cause: view.Err()}
		}
		if uint64(q.Fence.Epoch) != in.Target.LifecycleEpoch {
			return queue.CodeStaleFence, nil
		}
		fence, err := fenceInTx(tx, meta, s.identity.Scope.ClusterUID, in.Token.NodeUID)
		if err != nil {
			return "", &Fault{Code: FaultCorrupt, Cause: err}
		}
		capability, err := capabilityInTx(tx, meta, s.identity, in.Token.NodeUID)
		if err != nil {
			return "", &Fault{Code: FaultCorrupt, Cause: err}
		}
		if !queue.ValidateServiceExecution(fence, capability, in) {
			return queue.CodeStaleFence, nil
		}
		return queue.CodeApplied, nil
	}
}

// ServiceExecutionCurrent在同一只读事务核验当前lifecycle、marker和完整grant，不修改数据。
func (s *StateStore) ServiceExecutionCurrent(execution queue.ServiceExecution) (bool, error) {
	if execution.Validate() != nil {
		return false, nil
	}
	if s == nil || s.db == nil {
		return false, &Fault{Code: FaultIO, Cause: errors.New("StateStore不可用")}
	}
	if s.hook != nil {
		if err := s.hook(Point("before_service_execution_observation")); err != nil {
			return false, &Fault{Code: FaultIO, Path: s.db.Path(), Cause: err}
		}
	}
	admit := s.serviceCommandAdmission(queue.DataExecutionSource{Service: &execution})
	var code queue.ResultCode
	err := s.db.View(func(tx *bbolt.Tx) error {
		meta, err := stateMeta(tx)
		if err != nil {
			return &Fault{Code: FaultCorrupt, Cause: err}
		}
		code, err = admit(tx, meta, queue.CmdClaim)
		return err
	})
	if err != nil {
		var fault *Fault
		if errors.As(err, &fault) {
			return false, err
		}
		return false, &Fault{Code: FaultIO, Path: s.db.Path(), Cause: err}
	}
	// 只读事务已经退出；观察结果暂停时不持数据库锁等待owner。
	if s.hook != nil {
		if err := s.hook(Point("after_service_execution_observation")); err != nil {
			return false, &Fault{Code: FaultIO, Path: s.db.Path(), Cause: err}
		}
	}
	return code == queue.CodeApplied, nil
}

// ApplyServiceCapability只能由已核验Meta grant的控制通道提交；业务不能顺便建立权限。
// 此处验证本Data组的确定性事实，不以一次本地调用冒充Meta grant的真实性证明。
func (s *StateStore) ApplyServiceCapability(entry raftpb.Entry, input queue.ServiceCapabilityInput) (AppliedServiceCapability, error) {
	if entry.Type != raftpb.EntryNormal {
		return AppliedServiceCapability{}, &Fault{Code: FaultCorrupt, Cause: errors.New("服务授权必须来自Normal条目")}
	}
	var output AppliedServiceCapability
	err := s.update(entry, func(tx *bbolt.Tx, meta *StateMeta) error {
		if meta.GenesisPosition.Index == 0 {
			return errors.New("Genesis前不能安装数据授权")
		}
		caps, _, capBytes, err := serviceCapabilityRowsInTx(tx, *meta, s.identity, true)
		if err != nil {
			return err
		}
		fences, _, fenceBytes, err := serviceFenceRowsInTx(tx, *meta, s.identity.Scope.ClusterUID, true)
		if err != nil {
			return err
		}
		var currentCap *queue.ServiceCapabilityRecord
		var currentFence *queue.ServiceFenceRecord
		for i := range caps {
			if caps[i].Input.Fence.Token.NodeUID == input.Fence.Token.NodeUID {
				currentCap = &caps[i]
				break
			}
		}
		for i := range fences {
			if fences[i].Token.NodeUID == input.Fence.Token.NodeUID {
				currentFence = &fences[i]
				break
			}
		}
		output = AppliedServiceCapability{Code: queue.ServiceFenceInvalidCommand, Record: currentCap, AppliedPosition: queue.Position{Index: entry.Index}}
		if input.Validate() != nil || !capabilityScopeMatches(input.Target, s.identity) {
			return nil
		}
		if !membershipTargetAllows(*meta, input.Target, input.Fence.Token.NodeUID) {
			output.Code = queue.ServiceFenceStale
			return nil
		}
		view := newTxView(tx, s.identity)
		q := view.Queue()
		if view.Err() != nil {
			return view.Err()
		}
		if uint64(q.Fence.Epoch) != input.Target.LifecycleEpoch {
			output.Code = queue.ServiceFenceStale
			return nil
		}
		nextFence, fenceCode, err := queue.ReduceServiceFence(currentFence, input.Fence, output.AppliedPosition)
		if err != nil {
			return err
		}
		if fenceCode != queue.ServiceFenceApplied && fenceCode != queue.ServiceFenceAlreadyApplied {
			output.Code = fenceCode
			return nil
		}
		nextCap, capCode, err := queue.ReduceServiceCapability(currentCap, input, output.AppliedPosition)
		if err != nil {
			return err
		}
		if capCode != queue.ServiceFenceApplied && capCode != queue.ServiceFenceAlreadyApplied {
			output.Code = capCode
			return nil
		}
		if capCode == queue.ServiceFenceAlreadyApplied && fenceCode == queue.ServiceFenceAlreadyApplied {
			output.Code = capCode
			return nil
		}
		if capCode != queue.ServiceFenceApplied {
			return errors.New("身份与能力转移不一致")
		}
		key := []byte(input.Fence.Token.NodeUID)
		capBucket, fenceBucket := tx.Bucket([]byte(BucketServiceCapabilities)), tx.Bucket([]byte(BucketServiceFences))
		capCount, fenceCount := uint64(len(caps)), uint64(len(fences))
		if currentCap != nil {
			capBytes -= uint64(len(key) + len(capBucket.Get(key)))
		} else {
			capCount++
		}
		if currentFence != nil {
			fenceBytes -= uint64(len(key) + len(fenceBucket.Get(key)))
		} else {
			fenceCount++
		}
		capBound := serviceCapabilityRowUpperBound(nextCap)
		if capCount > maxServiceCapabilityHeads || capBound+uint64(len(key)) > maxServiceCapabilityRowBytes || capBound+uint64(len(key)) > maxServiceCapabilityBytes-capBytes || fenceCount > maxServiceFenceHeads || capBound+uint64(len(key)) > maxServiceFenceBytes-fenceBytes {
			output.Code = queue.ServiceFenceResourceLimit
			return nil
		}
		capValue, err := encodeRow(nextCap)
		if err != nil {
			return err
		}
		if uint64(len(capValue)) > capBound {
			return errors.New("服务授权行预检上界失效")
		}
		fenceValue, err := encodeRow(nextFence)
		if err != nil {
			return err
		}
		if capCount > maxServiceCapabilityHeads || len(key)+len(capValue) > maxServiceCapabilityRowBytes || uint64(len(key)+len(capValue)) > maxServiceCapabilityBytes-capBytes || fenceCount > maxServiceFenceHeads || len(fenceValue) > maxServiceFenceValueBytes || uint64(len(key)+len(fenceValue)) > maxServiceFenceBytes-fenceBytes {
			output.Code = queue.ServiceFenceResourceLimit
			return nil
		}
		if fenceCode == queue.ServiceFenceApplied {
			if err := fenceBucket.Put(key, fenceValue); err != nil {
				return err
			}
		}
		if err := capBucket.Put(key, capValue); err != nil {
			return err
		}
		candidate := *meta
		candidate.AppliedIndex, candidate.AppliedTerm = entry.Index, entry.Term
		candidate.ServiceFences = ServiceFenceSummary{Count: fenceCount}
		candidate.ServiceCapabilities = ServiceCapabilitySummary{Count: capCount}
		_, fs, _, err := serviceFenceRowsInTx(tx, candidate, s.identity.Scope.ClusterUID, false)
		if err != nil {
			return err
		}
		candidate.ServiceFences = fs
		_, cs, _, err := serviceCapabilityRowsInTx(tx, candidate, s.identity, false)
		if err != nil {
			return err
		}
		meta.ServiceFences, meta.ServiceCapabilities = fs, cs
		output.Code, output.Record = queue.ServiceFenceApplied, &nextCap
		return nil
	})
	if err != nil {
		return AppliedServiceCapability{}, err
	}
	return output, nil
}

func (s *StateStore) ServiceCapabilities() ([]queue.ServiceCapabilityRecord, error) {
	var records []queue.ServiceCapabilityRecord
	err := s.db.View(func(tx *bbolt.Tx) error {
		meta, err := stateMeta(tx)
		if err != nil {
			return &Fault{Code: FaultCorrupt, Cause: err}
		}
		records, _, _, err = serviceCapabilityRowsInTx(tx, meta, s.identity, true)
		if err != nil {
			return &Fault{Code: FaultCorrupt, Cause: err}
		}
		return nil
	})
	return records, err
}

// ValidateServiceCapabilityFloor允许高代身份使旧授权失效，但不能复活同代旧grant。
func ValidateServiceCapabilityFloor(current, candidate []queue.ServiceCapabilityRecord, candidateFences []queue.ServiceFenceRecord) error {
	if len(current) > maxServiceCapabilityHeads || len(candidate) > maxServiceCapabilityHeads || len(candidateFences) > maxServiceFenceHeads {
		return errors.New("服务授权floor计数超限")
	}
	index := func(rows []queue.ServiceCapabilityRecord) (map[string]queue.ServiceCapabilityRecord, error) {
		out := make(map[string]queue.ServiceCapabilityRecord, len(rows))
		for _, r := range rows {
			if r.Validate() != nil {
				return nil, errors.New("服务授权floor记录损坏")
			}
			n := r.Input.Fence.Token.NodeUID
			if _, ok := out[n]; ok {
				return nil, errors.New("服务授权floor重复节点")
			}
			out[n] = r
		}
		return out, nil
	}
	old, err := index(current)
	if err != nil {
		return err
	}
	next, err := index(candidate)
	if err != nil {
		return err
	}
	fences := make(map[string]queue.ServiceFenceRecord, len(candidateFences))
	for _, f := range candidateFences {
		if f.Validate() != nil {
			return errors.New("候选授权floor围栏无效")
		}
		if _, ok := fences[f.Token.NodeUID]; ok {
			return errors.New("候选授权floor重复围栏")
		}
		fences[f.Token.NodeUID] = f
	}
	for node, record := range next {
		fence, ok := fences[node]
		if !ok || !capabilityHasConsistentFence(record, &fence) {
			return errors.New("候选授权缺少一致的身份围栏")
		}
	}
	for node, before := range old {
		after, ok := next[node]
		if !ok {
			f, exists := fences[node]
			if !exists || f.Token.ClusterUID != before.Input.Fence.Token.ClusterUID || f.Token.MetaGroupUID != before.Input.Fence.Token.MetaGroupUID || f.Token.Epoch <= before.Input.Fence.Token.Epoch || f.ClaimPosition.Index <= before.Input.GrantPosition.Index || f.InstalledPosition.Index <= before.InstalledPosition.Index {
				return errors.New("候选快照丢失仍有效的授权floor")
			}
			continue
		}
		if after == before {
			continue
		}
		if after.InstalledPosition.Index <= before.InstalledPosition.Index {
			return errors.New("候选授权Data安装位置倒退或同位置改写")
		}
		_, code, err := queue.ReduceServiceCapability(&before, after.Input, after.InstalledPosition)
		if err != nil || code != queue.ServiceFenceApplied {
			return errors.New("候选快照授权版本倒退或同版本改写")
		}
	}
	return nil
}
