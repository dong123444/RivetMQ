package meta

import (
	"errors"

	"github.com/dong123444/RivetMQ/internal/queue"
)

type QueueDefinition struct {
	UID                   queue.QueueUID
	Name                  string
	Revision              uint64
	Policy                queue.TaskPolicySnapshot
	RF                    uint8
	DevelopmentSingleNode bool
	LifecycleEpoch        uint64
	Mode                  queue.QueueMode
	Partitions            []queue.PartitionUID
}

type PartitionState string

const (
	PartitionCreating PartitionState = "CREATING"
	PartitionActive   PartitionState = "ACTIVE"
)

type ReplicaPlacement struct {
	NodeUID   NodeUID
	ReplicaID uint64
}

type PartitionDefinition struct {
	UID            queue.PartitionUID
	QueueUID       queue.QueueUID
	OwnerGroupUID  queue.OwnerGroupUID
	PlacementEpoch uint64
	State          PartitionState
	Replicas       []ReplicaPlacement
}

// Validate 校验队列定义及其有序分区 UID 列表。
func (q QueueDefinition) Validate() error {
	if err := validateMetaText(string(q.UID), 1, 128); err != nil {
		return errors.New("Queue UID 无效: " + err.Error())
	}
	if err := validateMetaText(q.Name, 1, 128); err != nil {
		return errors.New("Queue 名称无效: " + err.Error())
	}
	if q.Revision == 0 {
		return errors.New("Queue revision 必须大于零")
	}
	if err := q.Policy.Validate(); err != nil {
		return err
	}
	if (q.RF == 1 && !q.DevelopmentSingleNode) || (q.RF == 3 && q.DevelopmentSingleNode) {
		return errors.New("RF=1 必须显式标记为开发单节点，RF=3 不能设置该标记")
	}
	if q.RF != 1 && q.RF != 3 {
		return errors.New("RF 只允许为 1 或 3")
	}
	if q.LifecycleEpoch == 0 {
		return errors.New("Queue lifecycle epoch 必须大于零")
	}
	switch q.Mode {
	case queue.ModeActive, queue.ModePausedPublish, queue.ModePausedClaim, queue.ModePausedAll,
		queue.ModeDraining, queue.ModeCreating, queue.ModeDeleted:
	default:
		return errors.New("未知 Queue mode")
	}
	if len(q.Partitions) == 0 || len(q.Partitions) > 1024 {
		return errors.New("Queue 分区数必须为 1 到 1024")
	}
	for i, uid := range q.Partitions {
		if err := validateMetaText(string(uid), 1, 128); err != nil {
			return errors.New("Partition UID 无效: " + err.Error())
		}
		if i > 0 && q.Partitions[i-1] >= uid {
			return errors.New("Queue 分区 UID 必须严格升序且不能重复")
		}
	}
	return nil
}

// Clone 返回队列定义的深复制。
func (q QueueDefinition) Clone() QueueDefinition {
	clone := q
	if q.Partitions != nil {
		clone.Partitions = make([]queue.PartitionUID, len(q.Partitions))
		copy(clone.Partitions, q.Partitions)
	}
	return clone
}

// Validate 校验分区身份、创建状态和副本计划。
func (p PartitionDefinition) Validate() error {
	if err := validateMetaText(string(p.UID), 1, 128); err != nil {
		return errors.New("Partition UID 无效: " + err.Error())
	}
	if err := validateMetaText(string(p.QueueUID), 1, 128); err != nil {
		return errors.New("Queue UID 无效: " + err.Error())
	}
	if err := validateMetaText(string(p.OwnerGroupUID), 1, 128); err != nil {
		return errors.New("OwnerGroup UID 无效: " + err.Error())
	}
	if p.PlacementEpoch == 0 {
		return errors.New("Partition placement epoch 必须大于零")
	}
	switch p.State {
	case PartitionCreating, PartitionActive:
	default:
		return errors.New("未知 Partition state")
	}
	if len(p.Replicas) != 1 && len(p.Replicas) != 3 {
		return errors.New("Partition 副本数只允许为 1 或 3")
	}
	seenNodes := make(map[NodeUID]struct{}, len(p.Replicas))
	for i, replica := range p.Replicas {
		if err := validateMetaText(string(replica.NodeUID), 1, 128); err != nil {
			return errors.New("副本 Node UID 无效: " + err.Error())
		}
		if replica.ReplicaID == 0 {
			return errors.New("Replica ID 必须大于零")
		}
		if i > 0 && p.Replicas[i-1].ReplicaID >= replica.ReplicaID {
			return errors.New("Replica ID 必须严格升序且不能重复")
		}
		if _, exists := seenNodes[replica.NodeUID]; exists {
			return errors.New("同一 Partition 的 Node UID 不能重复")
		}
		seenNodes[replica.NodeUID] = struct{}{}
	}
	return nil
}

// ValidateFor 校验分区与队列之间的归属、成员关系和 RF 一致性。
func (p PartitionDefinition) ValidateFor(q QueueDefinition) error {
	if err := q.Validate(); err != nil {
		return err
	}
	if err := p.Validate(); err != nil {
		return err
	}
	if p.QueueUID != q.UID {
		return errors.New("Partition 所属 Queue UID 与 Queue 不匹配")
	}
	found := false
	for _, uid := range q.Partitions {
		if uid == p.UID {
			found = true
			break
		}
	}
	if !found {
		return errors.New("Partition UID 不属于 Queue 分区集合")
	}
	if len(p.Replicas) != int(q.RF) {
		return errors.New("Partition 副本数与 Queue RF 不匹配")
	}
	return nil
}

// Clone 返回分区定义的深复制。
func (p PartitionDefinition) Clone() PartitionDefinition {
	clone := p
	if p.Replicas != nil {
		clone.Replicas = make([]ReplicaPlacement, len(p.Replicas))
		copy(clone.Replicas, p.Replicas)
	}
	return clone
}
