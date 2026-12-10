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
	maxServiceFenceHeads      = 1024
	maxServiceFenceValueBytes = 4096
	maxServiceFenceBytes      = 4 << 20
	serviceFenceDigestDomain  = "rivetmq.partition.service-fences.v1"
)

type ServiceFenceSummary struct {
	Count  uint64
	Digest [32]byte
}
type AppliedServiceFence struct {
	Code            queue.ServiceFenceCode
	Record          *queue.ServiceFenceRecord
	AppliedPosition queue.Position
}

// scanServiceFenceRows在复制前检查实际存储字节；摘要覆盖规范完整行封装。
func scanServiceFenceRows(meta StateMeta, cluster string, visit func(func([]byte, []byte) error) error, checkDigest bool) ([]queue.ServiceFenceRecord, ServiceFenceSummary, uint64, error) {
	if meta.ServiceFences.Count > maxServiceFenceHeads {
		return nil, ServiceFenceSummary{}, 0, errors.New("服务围栏计数超限")
	}
	h := sha256.New()
	h.Write([]byte(serviceFenceDigestDomain))
	h.Write([]byte{0})
	writeLength := func(n uint64) { var b [8]byte; binary.BigEndian.PutUint64(b[:], n); h.Write(b[:]) }
	writeLength(meta.ServiceFences.Count)
	var total uint64
	var previous []byte
	records := make([]queue.ServiceFenceRecord, 0)
	err := visit(func(k, v []byte) error {
		if len(records) >= maxServiceFenceHeads || len(k) < 1 || len(k) > 128 || len(v) == 0 || len(v) > maxServiceFenceValueBytes || uint64(len(k)+len(v)) > maxServiceFenceBytes-total || previous != nil && bytes.Compare(previous, k) >= 0 {
			return errors.New("服务围栏行、顺序或预算无效")
		}
		total += uint64(len(k) + len(v))
		record, err := decodeRow[queue.ServiceFenceRecord](v)
		if err != nil {
			return err
		}
		if record.Validate() != nil || record.Token.ClusterUID != cluster || !bytes.Equal(k, []byte(record.Token.NodeUID)) || meta.GenesisPosition.Index == 0 || record.InstalledPosition.Index <= meta.GenesisPosition.Index || record.InstalledPosition.Index > meta.AppliedIndex {
			return errors.New("服务围栏作用域或Data位置无效")
		}
		writeLength(uint64(len(k)))
		h.Write(k)
		writeLength(uint64(len(v)))
		h.Write(v)
		previous = bytes.Clone(k)
		records = append(records, record)
		return nil
	})
	if err != nil {
		return nil, ServiceFenceSummary{}, 0, err
	}
	summary := ServiceFenceSummary{Count: uint64(len(records))}
	if len(records) > 0 {
		copy(summary.Digest[:], h.Sum(nil))
	}
	if summary.Count != meta.ServiceFences.Count || checkDigest && summary != meta.ServiceFences {
		return nil, ServiceFenceSummary{}, 0, errors.New("服务围栏完整性摘要不匹配")
	}
	return records, summary, total, nil
}

func serviceFenceRowsInTx(tx *bbolt.Tx, meta StateMeta, cluster string, checkDigest bool) ([]queue.ServiceFenceRecord, ServiceFenceSummary, uint64, error) {
	bucket := tx.Bucket([]byte(BucketServiceFences))
	if bucket == nil || bucket.Sequence() != 0 {
		return nil, ServiceFenceSummary{}, 0, errors.New("服务围栏强制桶缺失或序列无效")
	}
	return scanServiceFenceRows(meta, cluster, func(yield func([]byte, []byte) error) error { return bucket.ForEach(yield) }, checkDigest)
}

func (s *StateStore) ApplyServiceFence(entry raftpb.Entry, input queue.ServiceFenceInput) (AppliedServiceFence, error) {
	if entry.Type != raftpb.EntryNormal {
		return AppliedServiceFence{}, &Fault{Code: FaultCorrupt, Cause: errors.New("服务围栏必须来自Normal日志")}
	}
	var result AppliedServiceFence
	err := s.update(entry, func(tx *bbolt.Tx, meta *StateMeta) error {
		if meta.GenesisPosition.Index == 0 {
			return errors.New("Genesis前不能安装服务围栏")
		}
		records, _, used, err := serviceFenceRowsInTx(tx, *meta, s.identity.Scope.ClusterUID, true)
		if err != nil {
			return err
		}
		var current *queue.ServiceFenceRecord
		for i := range records {
			if records[i].Token.NodeUID == input.Token.NodeUID {
				copyRecord := records[i]
				current = &copyRecord
				break
			}
		}
		result = AppliedServiceFence{Code: queue.ServiceFenceInvalidCommand, Record: current, AppliedPosition: queue.Position{Index: entry.Index}}
		if input.Validate() != nil || input.Token.ClusterUID != s.identity.Scope.ClusterUID {
			return nil
		}
		candidate, code, err := queue.ReduceServiceFence(current, input, result.AppliedPosition)
		if err != nil {
			return err
		}
		result.Code = code
		if code != queue.ServiceFenceApplied {
			return nil
		}
		capabilities, _, _, err := serviceCapabilityRowsInTx(tx, *meta, s.identity, true)
		if err != nil {
			return err
		}
		for _, capability := range capabilities {
			if capability.Input.Fence.Token.NodeUID == input.Token.NodeUID && !capabilityHasConsistentFence(capability, &candidate) {
				result.Code = queue.ServiceFenceConflict
				return nil
			}
		}
		encoded, err := encodeRow(candidate)
		if err != nil {
			return err
		}
		bucket := tx.Bucket([]byte(BucketServiceFences))
		key := []byte(input.Token.NodeUID)
		count := uint64(len(records))
		if current != nil {
			used -= uint64(len(key) + len(bucket.Get(key)))
		} else {
			count++
		}
		if count > maxServiceFenceHeads || len(encoded) > maxServiceFenceValueBytes || uint64(len(key)+len(encoded)) > maxServiceFenceBytes-used {
			result.Code = queue.ServiceFenceResourceLimit
			return nil
		}
		if err = bucket.Put(key, encoded); err != nil {
			return err
		}
		candidateMeta := *meta
		candidateMeta.AppliedIndex = entry.Index
		candidateMeta.AppliedTerm = entry.Term
		candidateMeta.ServiceFences = ServiceFenceSummary{Count: count}
		_, summary, _, err := serviceFenceRowsInTx(tx, candidateMeta, s.identity.Scope.ClusterUID, false)
		if err != nil {
			return err
		}
		meta.ServiceFences = summary
		copyRecord := candidate
		result.Record = &copyRecord
		return nil
	})
	if err != nil {
		return AppliedServiceFence{}, err
	}
	return result, nil
}

// ServiceFences只返回经完整表校验的独立值，不把损坏当空表。
func (s *StateStore) ServiceFences() ([]queue.ServiceFenceRecord, error) {
	var records []queue.ServiceFenceRecord
	err := s.db.View(func(tx *bbolt.Tx) error {
		meta, err := stateMeta(tx)
		if err != nil {
			return &Fault{Code: FaultCorrupt, Cause: err}
		}
		records, _, _, err = serviceFenceRowsInTx(tx, meta, s.identity.Scope.ClusterUID, true)
		if err != nil {
			return &Fault{Code: FaultCorrupt, Cause: err}
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return records, nil
}

func (s *StateStore) ServiceFence(nodeUID string) (queue.ServiceFenceRecord, bool, error) {
	if len(nodeUID) < 1 || len(nodeUID) > 128 || !utf8.ValidString(nodeUID) || strings.TrimSpace(nodeUID) != nodeUID {
		return queue.ServiceFenceRecord{}, false, errors.New("服务节点UID无效")
	}
	records, err := s.ServiceFences()
	if err != nil {
		return queue.ServiceFenceRecord{}, false, err
	}
	for _, record := range records {
		if record.Token.NodeUID == nodeUID {
			return record, true, nil
		}
	}
	return queue.ServiceFenceRecord{}, false, nil
}

// ValidateServiceFenceFloor保留当前已知事实，不接受自洽但倒退的候选快照。
func ValidateServiceFenceFloor(current, candidate []queue.ServiceFenceRecord) error {
	index := func(records []queue.ServiceFenceRecord) (map[string]queue.ServiceFenceRecord, error) {
		if len(records) > maxServiceFenceHeads {
			return nil, errors.New("服务围栏floor超限")
		}
		out := make(map[string]queue.ServiceFenceRecord, len(records))
		for _, record := range records {
			if record.Validate() != nil {
				return nil, errors.New("服务围栏floor记录无效")
			}
			if _, ok := out[record.Token.NodeUID]; ok {
				return nil, errors.New("服务围栏floor重复节点")
			}
			out[record.Token.NodeUID] = record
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
	for node, previous := range old {
		record, ok := next[node]
		if !ok {
			return errors.New("候选快照丢失服务围栏")
		}
		if record.Token.ClusterUID != previous.Token.ClusterUID || record.Token.MetaGroupUID != previous.Token.MetaGroupUID || record.Token.Epoch < previous.Token.Epoch {
			return errors.New("候选快照服务围栏权威域或代次倒退")
		}
		if record.Token.Epoch == previous.Token.Epoch {
			if record != previous {
				return errors.New("候选快照更换同代服务围栏")
			}
		} else if record.ClaimPosition.Index <= previous.ClaimPosition.Index || record.InstalledPosition.Index <= previous.InstalledPosition.Index {
			return errors.New("候选快照服务围栏来源或Data安装位置倒退")
		}
	}
	return nil
}
