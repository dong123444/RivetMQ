package metastore

import (
	"bytes"
	"errors"
	"slices"
	"sort"

	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/queue"
	bolt "go.etcd.io/bbolt"
)

type QueueTopology struct {
	Cutovers   []ReplicaCutoverView            `json:",omitempty"`
	Births     []meta.ReplicaReplacementRecord `json:",omitempty"`
	Definition meta.QueueDefinition
	Partitions []meta.PartitionDefinition
	Nodes      []meta.NodeRecord
	Creation   *meta.CreationRecord
	Receipts   []meta.ReplicaReadiness
}

func (t QueueTopology) Clone() QueueTopology {
	clone := t
	clone.Cutovers = slices.Clone(t.Cutovers)
	clone.Births = slices.Clone(t.Births)
	for n := range clone.Births {
		clone.Births[n] = clone.Births[n].Clone()
	}
	for n := range clone.Cutovers {
		clone.Cutovers[n] = clone.Cutovers[n].Clone()
	}
	clone.Definition = t.Definition.Clone()
	if t.Partitions != nil {
		clone.Partitions = make([]meta.PartitionDefinition, len(t.Partitions))
		for i := range t.Partitions {
			clone.Partitions[i] = t.Partitions[i].Clone()
		}
	}
	if t.Nodes != nil {
		clone.Nodes = append([]meta.NodeRecord(nil), t.Nodes...)
	}
	if t.Creation != nil {
		value := *t.Creation
		clone.Creation = &value
	}
	if t.Receipts != nil {
		clone.Receipts = make([]meta.ReplicaReadiness, len(t.Receipts))
		for i := range t.Receipts {
			clone.Receipts[i] = t.Receipts[i].Clone()
		}
	}
	return clone
}

type AssignmentCursor struct{ PartitionUID queue.PartitionUID }
type NodeAssignments struct {
	Partitions   []meta.PartitionDefinition
	Next         *AssignmentCursor
	Replacements []ReplacementWork `json:",omitempty"`
}

func (a NodeAssignments) Clone() NodeAssignments {
	clone := a
	clone.Replacements = slices.Clone(a.Replacements)
	if a.Partitions != nil {
		clone.Partitions = make([]meta.PartitionDefinition, len(a.Partitions))
		for i := range a.Partitions {
			clone.Partitions[i] = a.Partitions[i].Clone()
		}
	}
	if a.Next != nil {
		next := *a.Next
		clone.Next = &next
	}
	return clone
}

func readQueueDataRoute(view *boltReadView, uid queue.QueueUID) (QueueTopology, bool, error) {
	definition, found := view.Queue(uid)
	if view.Error() != nil {
		return QueueTopology{}, false, view.Error()
	}
	if !found {
		return QueueTopology{}, false, nil
	}
	if definition.UID != uid || definition.Validate() != nil {
		return QueueTopology{}, false, errors.New("Queue topology 定义无效")
	}
	topology := QueueTopology{Definition: definition.Clone(), Partitions: make([]meta.PartitionDefinition, 0, len(definition.Partitions))}
	for _, partitionUID := range definition.Partitions {
		part, ok := view.Partition(partitionUID)
		if !ok || view.Error() != nil || part.ValidateFor(definition) != nil {
			if view.Error() != nil {
				return QueueTopology{}, false, view.Error()
			}
			return QueueTopology{}, false, errors.New("Queue topology Partition 缺失或无效")
		}
		topology.Partitions = append(topology.Partitions, part.Clone())
	}
	return topology, true, nil
}

func readQueueTopology(tx *bolt.Tx, uid queue.QueueUID) (QueueTopology, bool, error) {
	view := &boltReadView{tx: tx}
	topology, found, err := readQueueDataRoute(view, uid)
	if err != nil || !found {
		return QueueTopology{}, found, err
	}
	nodes := make(map[meta.NodeUID]meta.NodeRecord)
	for _, part := range topology.Partitions {
		for _, placement := range part.Replicas {
			// 同一只读事务内，已校验的节点记录可供其他分区复用。
			if _, found := nodes[placement.NodeUID]; found {
				continue
			}
			node, ok := view.Node(placement.NodeUID)
			if !ok || view.Error() != nil {
				if view.Error() != nil {
					return QueueTopology{}, false, view.Error()
				}
				return QueueTopology{}, false, errors.New("Queue topology replica Node 缺失")
			}
			nodes[node.UID] = node
		}
	}
	for _, node := range nodes {
		topology.Nodes = append(topology.Nodes, node.Clone())
	}
	sort.Slice(topology.Nodes, func(i, j int) bool {
		return bytes.Compare([]byte(topology.Nodes[i].UID), []byte(topology.Nodes[j].UID)) < 0
	})
	creation, hasCreation := view.Creation(uid)
	if view.Error() != nil {
		return QueueTopology{}, false, view.Error()
	}
	if hasCreation {
		topology.Creation = &creation
		for _, part := range topology.Partitions {
			placements := part.Replicas
			if id := tx.Bucket(bucketReplicaCutoverHead).Get([]byte(part.UID)); id != nil {
				if view.meta == (meta.StateMeta{}) {
					var err error
					view.meta, err = loadLogicalMeta(tx)
					if err != nil {
						return QueueTopology{}, false, err
					}
				}
				cut, found, err := readCurrentCutover(view, part)
				if err != nil {
					return QueueTopology{}, false, err
				}
				if found {
					topology.Cutovers = append(topology.Cutovers, cut)
					g, ok := view.ReplacementGenesis(cut.Intent)
					if !ok {
						return QueueTopology{}, false, view.Error()
					}
					placements = g.Replicas
					for _, member := range part.Replicas {
						if slices.Contains(g.Replicas, member) {
							continue
						}
						birthID := tx.Bucket(bucketReplicaBirths).Get(encodeReplicaID(member.ReplicaID))
						birth, ok := view.ReplicaReplacement(meta.ActionID(birthID))
						if !ok || birth.PartitionUID != part.UID || birth.TargetNodeUID != member.NodeUID || birth.TargetReplicaID != member.ReplicaID || birth.TargetPlacementEpoch > part.PlacementEpoch {
							return QueueTopology{}, false, errors.Join(view.Error(), errors.New("正式加入者缺少不可变出生索引"))
						}
						topology.Births = append(topology.Births, birth)
					}
				}
			}
			for _, placement := range placements {
				receipt, ok := view.Readiness(creation.AttemptID, part.UID, placement.ReplicaID)
				if view.Error() != nil {
					return QueueTopology{}, false, view.Error()
				}
				if ok {
					topology.Receipts = append(topology.Receipts, receipt.Clone())
				}
			}
		}
	}
	sort.Slice(topology.Receipts, func(i, j int) bool {
		if topology.Receipts[i].Scope.PartitionUID != topology.Receipts[j].Scope.PartitionUID {
			return bytes.Compare([]byte(topology.Receipts[i].Scope.PartitionUID), []byte(topology.Receipts[j].Scope.PartitionUID)) < 0
		}
		return topology.Receipts[i].ReplicaID < topology.Receipts[j].ReplicaID
	})
	return topology.Clone(), true, nil
}

func readNodeAssignments(tx *bolt.Tx, nodeUID meta.NodeUID, cursor *AssignmentCursor, limit uint32) (NodeAssignments, error) {
	page, err := readPartitionPage(tx, nodeUID, cursor, limit, false)
	if err != nil || cursor != nil {
		return page, err
	}
	page.Replacements, err = readReplacementWork(tx, nodeUID)
	return page, err
}

// readPartitionPage全局模式每页最多解码limit+1条，不扫描过滤整个目录。
func readPartitionPage(tx *bolt.Tx, nodeUID meta.NodeUID, cursor *AssignmentCursor, limit uint32, all bool) (NodeAssignments, error) {
	result := NodeAssignments{Partitions: make([]meta.PartitionDefinition, 0, limit)}
	bucket := tx.Bucket(bucketPartitions)
	if bucket == nil {
		return NodeAssignments{}, errors.New("partitions bucket 缺失")
	}
	c := bucket.Cursor()
	var key, value []byte
	if cursor == nil {
		key, value = c.First()
	} else {
		key, value = c.Seek([]byte(cursor.PartitionUID))
		if key != nil && bytes.Equal(key, []byte(cursor.PartitionUID)) {
			key, value = c.Next()
		}
	}
	for ; key != nil; key, value = c.Next() {
		var part meta.PartitionDefinition
		if err := decodeState(value, &part); err != nil {
			return NodeAssignments{}, err
		}
		if string(part.UID) != string(key) || part.Validate() != nil {
			return NodeAssignments{}, errors.New("partition key 与内容不一致")
		}
		assigned := all
		for _, placement := range part.Replicas {
			if placement.NodeUID == nodeUID {
				assigned = true
				break
			}
		}
		if !assigned {
			continue
		}
		if uint32(len(result.Partitions)) == limit {
			last := result.Partitions[len(result.Partitions)-1].UID
			result.Next = &AssignmentCursor{PartitionUID: last}
			break
		}
		result.Partitions = append(result.Partitions, part.Clone())
	}
	return result.Clone(), nil
}
