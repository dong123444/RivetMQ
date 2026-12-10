package auth

import (
	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/queue"
)

// DeliveryReadRequest 构造绑定实际队列、分区及 OwnerGroup 的消费只读授权请求。
func DeliveryReadRequest(queueUID queue.QueueUID, partitionUID queue.PartitionUID, ownerGroupUID queue.OwnerGroupUID, lifecycleEpoch uint64) ResourceRequest {
	return ResourceRequest{
		Scope:          ScopeDelivery,
		QueueUIDs:      []queue.QueueUID{queueUID},
		PartitionUID:   partitionUID,
		OwnerGroupUID:  ownerGroupUID,
		LifecycleEpoch: lifecycleEpoch,
		Permission:     Permission(meta.PermissionQueueConsume),
	}
}
