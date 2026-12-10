package partition

import "sync"

const maxNodeSnapshotWorkers = 2

// SnapshotBudget 在同一节点的分区间共享快照工作额度。
type SnapshotBudget struct {
	mu       sync.Mutex
	inFlight uint64
}

// NewSnapshotBudget 创建最多允许两个并发快照工作的节点预算。
func NewSnapshotBudget() *SnapshotBudget { return &SnapshotBudget{} }

// TryAcquire 为一项快照工作预留节点额度。
func (b *SnapshotBudget) TryAcquire() bool {
	if b == nil {
		return false
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.inFlight >= maxNodeSnapshotWorkers {
		return false
	}
	b.inFlight++
	return true
}

// Release 释放一项已完成工作，重复释放不会令计数下溢。
func (b *SnapshotBudget) Release() {
	if b == nil {
		return
	}
	b.mu.Lock()
	if b.inFlight > 0 {
		b.inFlight--
	}
	b.mu.Unlock()
}

// InFlight 返回当前节点快照工作数。
func (b *SnapshotBudget) InFlight() uint64 {
	if b == nil {
		return 0
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.inFlight
}
