package partition

import "sync"

const (
	maxPartitionClaimWaiters = 1024
	maxNodeClaimWaiters      = 8192
	maxActiveClaimBytes      = uint64(64 << 20)
)

// ClaimBudget 在同一节点的分区 owner 间共享领取等待与活动字节额度。
type ClaimBudget struct {
	mu          sync.Mutex
	waiters     uint64
	activeBytes uint64
}

// NewClaimBudget 创建固定上限的节点级领取预算。
func NewClaimBudget() *ClaimBudget {
	return &ClaimBudget{}
}

func (b *ClaimBudget) acquireWaiter() bool {
	if b == nil {
		return false
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.waiters >= maxNodeClaimWaiters {
		return false
	}
	b.waiters++
	return true
}

func (b *ClaimBudget) releaseWaiter() {
	if b == nil {
		return
	}
	b.mu.Lock()
	if b.waiters > 0 {
		b.waiters--
	}
	b.mu.Unlock()
}

func (b *ClaimBudget) acquireBytes(size uint64) bool {
	if b == nil || size == 0 || size > maxActiveClaimBytes {
		return false
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if size > maxActiveClaimBytes-b.activeBytes {
		return false
	}
	b.activeBytes += size
	return true
}

func (b *ClaimBudget) releaseBytes(size uint64) {
	if b == nil || size == 0 {
		return
	}
	b.mu.Lock()
	if size >= b.activeBytes {
		b.activeBytes = 0
	} else {
		b.activeBytes -= size
	}
	b.mu.Unlock()
}

// Snapshot 返回节点领取等待数与活动字节数的原子快照。
func (b *ClaimBudget) Snapshot() (waiters, activeBytes uint64) {
	if b == nil {
		return 0, 0
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.waiters, b.activeBytes
}
