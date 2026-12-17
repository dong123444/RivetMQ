package client

import (
	"errors"
	"sort"
	"sync/atomic"
)

// RouteCache 以不可变快照和 revision 比较交换发布发现结果。
type RouteCache struct {
	value atomic.Pointer[QueueDescription]
}

func NewRouteCache() *RouteCache { return &RouteCache{} }

func (c *RouteCache) Load() (QueueDescription, bool) {
	v := c.value.Load()
	if v == nil {
		return QueueDescription{}, false
	}
	return cloneQueueDescription(*v), true
}

func (c *RouteCache) StoreIfNewer(next QueueDescription) (bool, error) {
	if err := validateQueueDescription(next); err != nil {
		return false, err
	}
	next = cloneQueueDescription(next)
	sort.Slice(next.Partitions, func(i, j int) bool { return next.Partitions[i].Index < next.Partitions[j].Index })
	for {
		old := c.value.Load()
		if old != nil {
			if old.ClusterUID != next.ClusterUID || old.QueueUID != next.QueueUID {
				return false, errors.New("route identity changed")
			}
			if next.DefinitionRevision < old.DefinitionRevision {
				return false, nil
			}
			if next.DefinitionRevision == old.DefinitionRevision {
				if !sameTopology(*old, next) {
					return false, errors.New("topology changed without definition revision")
				}
				preserveOlderLeaders(*old, &next)
			}
			if next.DefinitionRevision > old.DefinitionRevision {
				preserveOlderLeaders(*old, &next)
			}
		}
		candidate := cloneQueueDescription(next)
		if c.value.CompareAndSwap(old, &candidate) {
			return true, nil
		}
	}
}

func validateQueueDescription(q QueueDescription) error {
	if q.ClusterUID == "" || q.QueueUID == "" || q.DefinitionRevision == 0 || len(q.Partitions) == 0 || len(q.Partitions) > 1024 {
		return errors.New("invalid queue description")
	}
	indexes := make([]bool, len(q.Partitions))
	uids := make(map[string]struct{}, len(q.Partitions))
	for _, partition := range q.Partitions {
		if int(partition.Index) >= len(indexes) || partition.PartitionUID == "" || partition.OwnerGroupUID == "" || partition.PlacementEpoch == 0 {
			return errors.New("invalid partition identity")
		}
		if indexes[partition.Index] {
			return errors.New("duplicate partition index")
		}
		indexes[partition.Index] = true
		if _, ok := uids[partition.PartitionUID]; ok {
			return errors.New("duplicate partition uid")
		}
		uids[partition.PartitionUID] = struct{}{}
		if partition.Ready && (partition.LeaderEndpoint == "" || partition.LeaderNodeUID == "" || partition.LeaderTerm == 0) {
			return errors.New("ready route lacks a verified leader hint")
		}
	}
	for _, present := range indexes {
		if !present {
			return errors.New("partition indexes are not contiguous")
		}
	}
	return nil
}

func sameTopology(a, b QueueDescription) bool {
	if len(a.Partitions) != len(b.Partitions) {
		return false
	}
	byIndex := make(map[uint32]PartitionRoute, len(a.Partitions))
	for _, p := range a.Partitions {
		byIndex[p.Index] = p
	}
	for _, p := range b.Partitions {
		old, ok := byIndex[p.Index]
		if !ok || old.PartitionUID != p.PartitionUID || old.OwnerGroupUID != p.OwnerGroupUID {
			return false
		}
	}
	return true
}

func preserveOlderLeaders(old QueueDescription, next *QueueDescription) {
	byUID := make(map[string]PartitionRoute, len(old.Partitions))
	for _, p := range old.Partitions {
		byUID[p.PartitionUID] = p
	}
	for i, p := range next.Partitions {
		previous, ok := byUID[p.PartitionUID]
		if !ok || previous.OwnerGroupUID != p.OwnerGroupUID || previous.Index != p.Index {
			continue
		}
		if previous.PlacementEpoch > p.PlacementEpoch {
			next.Partitions[i] = previous
			continue
		}
		if previous.PlacementEpoch != p.PlacementEpoch || p.LeaderTerm >= previous.LeaderTerm {
			continue
		}
		next.Partitions[i].LeaderEndpoint = previous.LeaderEndpoint
		next.Partitions[i].LeaderAdminEndpoint = previous.LeaderAdminEndpoint
		next.Partitions[i].LeaderNodeUID = previous.LeaderNodeUID
		next.Partitions[i].LeaderTerm = previous.LeaderTerm
		// 保留较高任期的主节点时，不能用低任期的就绪状态激活它。
		next.Partitions[i].Ready = p.Ready && previous.Ready
	}
}

func cloneQueueDescription(q QueueDescription) QueueDescription {
	q.Partitions = append([]PartitionRoute(nil), q.Partitions...)
	return q
}
