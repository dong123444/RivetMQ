package queue

import "sort"

// batchOverlay 在不修改输入视图的前提下，把前项候选供后项读取。
type batchOverlay struct {
	base ReadView

	queue     QueueState
	fenceSet  bool
	retention *RetentionState

	tasks          map[EntryID]TaskRecord
	taskDelete     map[EntryID]bool
	renew          map[EntryID]RenewReceipt
	completion     map[EntryID]CompletionReceipt
	disposition    map[EntryID]DispositionReceipt
	leaseDelete    map[EntryID]bool
	terminal       map[RetentionSequence]TerminalReceipt
	terminalDelete map[RetentionSequence]bool
	audit          map[RetentionSequence]AuditRecord
	auditDelete    map[RetentionSequence]bool
	actions        map[ActionID]AdminActionReceipt
	actionDelete   map[ActionID]bool
}

func newBatchOverlay(base ReadView) *batchOverlay {
	return &batchOverlay{
		base: base, queue: base.Queue(),
		tasks: make(map[EntryID]TaskRecord), taskDelete: make(map[EntryID]bool),
		renew: make(map[EntryID]RenewReceipt), completion: make(map[EntryID]CompletionReceipt),
		disposition: make(map[EntryID]DispositionReceipt), leaseDelete: make(map[EntryID]bool),
		terminal: make(map[RetentionSequence]TerminalReceipt), terminalDelete: make(map[RetentionSequence]bool),
		audit: make(map[RetentionSequence]AuditRecord), auditDelete: make(map[RetentionSequence]bool),
		actions: make(map[ActionID]AdminActionReceipt), actionDelete: make(map[ActionID]bool),
	}
}

func (v *batchOverlay) Queue() QueueState { return v.queue }

func (v *batchOverlay) Task(id EntryID) (TaskRecord, bool) {
	if value, ok := v.tasks[id]; ok {
		return value.Clone(), true
	}
	if v.taskDelete[id] {
		return TaskRecord{}, false
	}
	return v.base.Task(id)
}

func (v *batchOverlay) RenewReceipt(id EntryID) (RenewReceipt, bool) {
	if value, ok := v.renew[id]; ok {
		return value, true
	}
	if v.leaseDelete[id] {
		return RenewReceipt{}, false
	}
	return v.base.RenewReceipt(id)
}
func (v *batchOverlay) CompletionReceipt(id EntryID) (CompletionReceipt, bool) {
	if value, ok := v.completion[id]; ok {
		return value, true
	}
	if v.leaseDelete[id] {
		return CompletionReceipt{}, false
	}
	return v.base.CompletionReceipt(id)
}
func (v *batchOverlay) DispositionReceipt(id EntryID) (DispositionReceipt, bool) {
	if value, ok := v.disposition[id]; ok {
		return value, true
	}
	if v.leaseDelete[id] {
		return DispositionReceipt{}, false
	}
	return v.base.DispositionReceipt(id)
}
func (v *batchOverlay) Retention() RetentionState {
	if v.retention != nil {
		return *v.retention
	}
	return v.base.Retention()
}
func (v *batchOverlay) TerminalReceipt(sequence RetentionSequence) (TerminalReceipt, bool) {
	if value, ok := v.terminal[sequence]; ok {
		return value, true
	}
	if v.terminalDelete[sequence] {
		return TerminalReceipt{}, false
	}
	return v.base.TerminalReceipt(sequence)
}
func (v *batchOverlay) AuditRecord(sequence RetentionSequence) (AuditRecord, bool) {
	if value, ok := v.audit[sequence]; ok {
		return value, true
	}
	if v.auditDelete[sequence] {
		return AuditRecord{}, false
	}
	return v.base.AuditRecord(sequence)
}
func (v *batchOverlay) AdminAction(id ActionID) (AdminActionReceipt, bool) {
	if value, ok := v.actions[id]; ok {
		return value, true
	}
	if v.actionDelete[id] {
		return AdminActionReceipt{}, false
	}
	return v.base.AdminAction(id)
}
func (v *batchOverlay) AdminActionBySequence(sequence RetentionSequence) (AdminActionReceipt, bool) {
	for _, value := range v.actions {
		if value.Sequence == sequence {
			return value, true
		}
	}
	baseValue, ok := v.base.AdminActionBySequence(sequence)
	if !ok {
		return AdminActionReceipt{}, false
	}
	if v.actionDelete[baseValue.ActionID] {
		return AdminActionReceipt{}, false
	}
	if _, replaced := v.actions[baseValue.ActionID]; replaced {
		return AdminActionReceipt{}, false
	}
	return baseValue, true
}

func (v *batchOverlay) add(batch MutationBatch) {
	if batch.RetentionWrite != nil {
		value := *batch.RetentionWrite
		v.retention = &value
	}
	if batch.FenceWrite != nil {
		v.queue.Fence = *batch.FenceWrite
		v.fenceSet = true
	}
	for _, value := range batch.TaskWrites {
		v.tasks[value.ID] = value.Clone()
		delete(v.taskDelete, value.ID)
	}
	for _, value := range batch.TaskDeletes {
		delete(v.tasks, value)
		v.taskDelete[value] = true
	}
	for _, value := range batch.RenewReceiptWrites {
		v.renew[value.EntryID] = value
	}
	for _, value := range batch.CompletionReceiptWrites {
		v.completion[value.EntryID] = value
	}
	for _, value := range batch.DispositionReceiptWrites {
		v.disposition[value.EntryID] = value
	}
	for _, value := range batch.LeaseReceiptDeletes {
		v.leaseDelete[value] = true
	}
	for _, value := range batch.TerminalWrites {
		v.terminal[value.Sequence] = value
		delete(v.terminalDelete, value.Sequence)
	}
	for _, value := range batch.TerminalDeletes {
		delete(v.terminal, value)
		v.terminalDelete[value] = true
	}
	for _, value := range batch.AuditWrites {
		v.audit[value.Sequence] = value
		delete(v.auditDelete, value.Sequence)
	}
	for _, value := range batch.AuditDeletes {
		delete(v.audit, value)
		v.auditDelete[value] = true
	}
	for _, value := range batch.AdminActionWrites {
		v.actions[value.ActionID] = value
		delete(v.actionDelete, value.ActionID)
	}
	for _, value := range batch.AdminActionDeletes {
		delete(v.actions, value)
		v.actionDelete[value] = true
	}
}

func (v *batchOverlay) mutation() MutationBatch {
	out := MutationBatch{}
	if v.fenceSet {
		fence := v.queue.Fence
		out.FenceWrite = &fence
	}
	if v.retention != nil {
		value := *v.retention
		out.RetentionWrite = &value
	}
	for _, value := range v.tasks {
		out.TaskWrites = append(out.TaskWrites, value.Clone())
	}
	for id := range v.taskDelete {
		out.TaskDeletes = append(out.TaskDeletes, id)
	}
	for _, value := range v.renew {
		out.RenewReceiptWrites = append(out.RenewReceiptWrites, value)
	}
	for _, value := range v.completion {
		out.CompletionReceiptWrites = append(out.CompletionReceiptWrites, value)
	}
	for _, value := range v.disposition {
		out.DispositionReceiptWrites = append(out.DispositionReceiptWrites, value)
	}
	for id := range v.leaseDelete {
		out.LeaseReceiptDeletes = append(out.LeaseReceiptDeletes, id)
	}
	for _, value := range v.terminal {
		out.TerminalWrites = append(out.TerminalWrites, value)
	}
	for id := range v.terminalDelete {
		out.TerminalDeletes = append(out.TerminalDeletes, id)
	}
	for _, value := range v.audit {
		out.AuditWrites = append(out.AuditWrites, value)
	}
	for id := range v.auditDelete {
		out.AuditDeletes = append(out.AuditDeletes, id)
	}
	for _, value := range v.actions {
		out.AdminActionWrites = append(out.AdminActionWrites, value)
	}
	for id := range v.actionDelete {
		out.AdminActionDeletes = append(out.AdminActionDeletes, id)
	}
	sort.Slice(out.TaskWrites, func(i, j int) bool { return entryIDLess(out.TaskWrites[i].ID, out.TaskWrites[j].ID) })
	sort.Slice(out.TaskDeletes, func(i, j int) bool { return entryIDLess(out.TaskDeletes[i], out.TaskDeletes[j]) })
	sort.Slice(out.RenewReceiptWrites, func(i, j int) bool {
		return entryIDLess(out.RenewReceiptWrites[i].EntryID, out.RenewReceiptWrites[j].EntryID)
	})
	sort.Slice(out.CompletionReceiptWrites, func(i, j int) bool {
		return entryIDLess(out.CompletionReceiptWrites[i].EntryID, out.CompletionReceiptWrites[j].EntryID)
	})
	sort.Slice(out.DispositionReceiptWrites, func(i, j int) bool {
		return entryIDLess(out.DispositionReceiptWrites[i].EntryID, out.DispositionReceiptWrites[j].EntryID)
	})
	sort.Slice(out.LeaseReceiptDeletes, func(i, j int) bool { return entryIDLess(out.LeaseReceiptDeletes[i], out.LeaseReceiptDeletes[j]) })
	sort.Slice(out.TerminalWrites, func(i, j int) bool { return out.TerminalWrites[i].Sequence < out.TerminalWrites[j].Sequence })
	sort.Slice(out.TerminalDeletes, func(i, j int) bool { return out.TerminalDeletes[i] < out.TerminalDeletes[j] })
	sort.Slice(out.AuditWrites, func(i, j int) bool { return out.AuditWrites[i].Sequence < out.AuditWrites[j].Sequence })
	sort.Slice(out.AuditDeletes, func(i, j int) bool { return out.AuditDeletes[i] < out.AuditDeletes[j] })
	sort.Slice(out.AdminActionWrites, func(i, j int) bool { return out.AdminActionWrites[i].ActionID < out.AdminActionWrites[j].ActionID })
	sort.Slice(out.AdminActionDeletes, func(i, j int) bool { return out.AdminActionDeletes[i] < out.AdminActionDeletes[j] })
	return out
}

func entryIDLess(a, b EntryID) bool {
	if a.PartitionUID != b.PartitionUID {
		return a.PartitionUID < b.PartitionUID
	}
	return a.Position.Compare(b.Position) < 0
}
