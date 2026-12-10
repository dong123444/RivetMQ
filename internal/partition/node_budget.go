package partition

import "sync"

const maxNodePublishBytes = uint64(64 << 20)

// PublishBudget 在同一节点的分区间共享发布中的完整编码帧额度。
type PublishBudget struct {
	mu       sync.Mutex
	inFlight uint64
}

// NewPublishBudget 创建固定上限为64MiB的节点发布预算。
func NewPublishBudget() *PublishBudget { return &PublishBudget{} }

// TryAcquire 在不超过节点总额度时预留完整帧字节。
func (b *PublishBudget) TryAcquire(size uint64) bool {
	if b == nil || size == 0 || size > maxNodePublishBytes {
		return false
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if size > maxNodePublishBytes-b.inFlight {
		return false
	}
	b.inFlight += size
	return true
}

// Release 释放已完成的帧预留，并防止重复释放造成下溢。
func (b *PublishBudget) Release(size uint64) {
	if b == nil || size == 0 {
		return
	}
	b.mu.Lock()
	if size >= b.inFlight {
		b.inFlight = 0
	} else {
		b.inFlight -= size
	}
	b.mu.Unlock()
}

// InFlightBytes 返回当前已预留的节点发布字节数。
func (b *PublishBudget) InFlightBytes() uint64 {
	if b == nil {
		return 0
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.inFlight
}
