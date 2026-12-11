package partition

import "sync"

const (
	maxPartitionClaimWaiters = 1024
	maxNodeClaimWaiters      = 8192
	maxActiveClaimBytes      = uint64(64 << 20)
)

// ClaimBudget 在同一节点的分区 owner 间共享领取预算。
type ClaimBudget struct {
	mu          sync.Mutex
	waiters     uint64
	activeBytes uint64
	peakBytes   uint64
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

// ClaimBytesReject 在字节预留失败哨兵之上附带拒绝时刻的预算占用快照。
// Unwrap 保持原哨兵的 errors.Is 语义，上层可用 errors.As 取出占用字节用于观测。
type ClaimBytesReject struct {
	err          error
	ActiveBytes  uint64
	RequestBytes uint64
}

func (e *ClaimBytesReject) Error() string { return e.err.Error() }
func (e *ClaimBytesReject) Unwrap() error { return e.err }

// acquireBytesInfo 尝试预留 size 字节；失败时同时返回拒绝瞬间的活动字节占用。
func (b *ClaimBudget) acquireBytesInfo(size uint64) (bool, uint64) {
	if b == nil || size == 0 || size > maxActiveClaimBytes {
		var active uint64
		if b != nil {
			b.mu.Lock()
			active = b.activeBytes
			b.mu.Unlock()
		}
		return false, active
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if size > maxActiveClaimBytes-b.activeBytes {
		return false, b.activeBytes
	}
	b.activeBytes += size
	b.peakBytes = max(b.peakBytes, b.activeBytes)
	return true, 0
}

func (b *ClaimBudget) acquireBytes(size uint64) bool {
	ok, _ := b.acquireBytesInfo(size)
	return ok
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

// PeakBytes 记录节点启动以来的最高实际预留量，覆盖采集间隔中的短时峰值。
func (b *ClaimBudget) PeakBytes() uint64 {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.peakBytes
}
