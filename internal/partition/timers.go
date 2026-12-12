package partition

import (
	"container/heap"
	"crypto/rand"
	"errors"
	"math"
	"math/big"
	"sort"
	"time"

	"github.com/dong123444/RivetMQ/internal/logcodec"
	"github.com/dong123444/RivetMQ/internal/queue"
	"github.com/dong123444/RivetMQ/internal/storage"
)

const maxTimerEntries = 4096

var errTimerCapacity = errors.New("租约计时器容量超过4096")

type leaseTimer struct {
	generation uint64
	token      queue.TokenHash
	revision   uint64
	started    time.Duration
	duration   time.Duration
	command    *queue.Command
}

// 重试索引是权威来源。窗口的一半保留给按位置轮转的任务，保证持续有
// 短退避到达时长退避也能走完。另一半允许更早到期的任务替换最晚项。
type retryWindow struct {
	timers         map[queue.EntryID]*retryTimer
	replaceable    retryHeap
	before         queue.EntryID
	priorityBefore queue.EntryID
	overflow       bool
}

type retryTimer struct {
	effect   queue.TimerEffect
	deadline uint64
	index    int // -1 表示本轮受保护
}

type retryHeap []*retryTimer

func (h retryHeap) Len() int { return len(h) }
func (h retryHeap) Less(i, j int) bool {
	if h[i].deadline != h[j].deadline {
		return h[i].deadline > h[j].deadline
	}
	return entryIDLess(h[j].effect.EntryID, h[i].effect.EntryID)
}
func (h retryHeap) Swap(i, j int) {
	h[i], h[j] = h[j], h[i]
	h[i].index, h[j].index = i, j
}
func (h *retryHeap) Push(x any) {
	timer := x.(*retryTimer)
	timer.index = len(*h)
	*h = append(*h, timer)
}
func (h *retryHeap) Pop() any {
	n := len(*h) - 1
	timer := (*h)[n]
	(*h)[n] = nil
	*h = (*h)[:n]
	return timer
}

func (w *retryWindow) remove(t *retryTimer) {
	if t.index >= 0 {
		heap.Remove(&w.replaceable, t.index)
	}
	delete(w.timers, t.effect.EntryID)
}

func (w *retryWindow) hasProtectedSlot() bool {
	return len(w.timers)-len(w.replaceable) < maxTimerEntries/2
}

func (w *retryWindow) start(effect queue.TimerEffect, now time.Duration, fromIndex bool) {
	if w.timers == nil {
		w.timers = make(map[queue.EntryID]*retryTimer)
	}
	if old := w.timers[effect.EntryID]; old != nil {
		w.remove(old)
	}
	// 两个非负 Duration 的和用 uint64 表示，避免极长退避发生有符号溢出。
	deadline := uint64(now) + uint64(effect.Duration)
	protected := w.hasProtectedSlot() && (fromIndex || !w.overflow)
	if !protected && len(w.replaceable) == maxTimerEntries/2 {
		w.overflow = true
		last := w.replaceable[0]
		if deadline >= last.deadline {
			return
		}
		w.remove(last)
	}
	timer := &retryTimer{effect: effect, deadline: deadline, index: -1}
	w.timers[effect.EntryID] = timer
	if !protected {
		heap.Push(&w.replaceable, timer)
	}
}

// 每轮至多查一页，倒序扫描避免游标永远追赶新增条目。窗口外没有
// 可证明的本地起点，补入后重新等待完整退避，不借用旧代次的时间。
func (w *retryWindow) refill(store *storage.StateStore, now time.Duration) error {
	if !w.overflow || len(w.timers) == maxTimerEntries {
		return nil
	}
	_, counts, err := store.CommittedView()
	if err != nil {
		return err
	}
	if counts.RetryPending <= uint64(len(w.timers)) {
		w.overflow, w.before, w.priorityBefore = false, queue.EntryID{}, queue.EntryID{}
		return nil
	}
	// 优先窗口的补入不能推进受保护窗口的游标，否则同一任务可能反复
	// 被换出而错过轮转。已在计时的任务提升到受保护窗口时保留截止时间。
	protect := w.hasProtectedSlot()
	cursor := &w.priorityBefore
	if protect {
		cursor = &w.before
	}
	page, more, err := store.RetryWindow(*cursor, 128)
	if err != nil {
		return err
	}
	for i, effect := range page {
		*cursor = effect.EntryID
		if timer := w.timers[effect.EntryID]; timer == nil {
			w.start(effect, now, true)
		} else if protect && timer.index >= 0 {
			heap.Remove(&w.replaceable, timer.index)
			timer.index = -1
		}
		if i+1 == len(page) && !more {
			*cursor = queue.EntryID{}
		}
		if len(w.timers) == maxTimerEntries || protect && !w.hasProtectedSlot() {
			break
		}
	}
	if len(page) == 0 {
		*cursor = queue.EntryID{}
	}
	if counts.RetryPending == uint64(len(w.timers)) {
		w.overflow, w.before, w.priorityBefore = false, queue.EntryID{}, queue.EntryID{}
	}
	return nil
}

type timerEngine struct {
	clock              MonoClock
	scope              logcodec.Scope
	term, session      uint64
	store              *storage.StateStore
	active             map[queue.EntryID]leaseTimer
	retries            retryWindow
	cooldowns          map[queue.WaitKey]queue.WaitRequirement
	cooldownObserver   *queue.WaitObserver
	retentionObservers map[queue.RetentionKind]*queue.WaitObserver
	cooldownScanKnown  bool
	cooldownScanIndex  uint64
	cooldownScanStore  *storage.StateStore
	retentionSnapshot  *retentionTimerSnapshot
}

type retentionTimerSnapshot struct {
	store      *storage.StateStore
	applied    uint64
	ownerState queue.OwnerGroupState
	state      queue.RetentionState
	windows    map[queue.RetentionKind][]queue.RetentionCandidate
}

func newTimerEngine(clock MonoClock, scope logcodec.Scope) *timerEngine {
	return &timerEngine{clock: clock, scope: scope, active: make(map[queue.EntryID]leaseTimer), cooldowns: make(map[queue.WaitKey]queue.WaitRequirement), retentionObservers: make(map[queue.RetentionKind]*queue.WaitObserver)}
}

// rebuild 丢弃旧运行的本地等待状态，并从当前单调时钟重新开始完整周期。
func (e *timerEngine) rebuild(term, session uint64, store *storage.StateStore) error {
	if e == nil || e.clock == nil || e.scope.OwnerGroupUID == "" || term == 0 || session == 0 || store == nil {
		return errors.New("timer rebuild 参数无效")
	}
	if e.term != 0 && (term < e.term || session <= e.session) {
		return errors.New("timer term/session 必须前进")
	}
	active := make(map[queue.EntryID]leaseTimer)
	var retries retryWindow
	started := e.clock.Now()
	if started < 0 {
		return errors.New("timer单调时钟不能为负数")
	}
	cooldownWaits := make([]queue.WaitRequirement, 0)
	_, counts, err := store.CommittedView()
	if err != nil {
		return err
	}
	if counts.Leased != 0 || counts.RetryPending != 0 || counts.DLQ != 0 {
		if err := store.VisitTasks(func(task queue.TaskRecord, _ storage.BodyRef) error {
			switch task.State {
			case queue.StateLeased:
				active[task.ID] = leaseTimer{generation: task.Generation, token: task.ActiveTokenHash, revision: task.LeaseRevision, started: e.clock.Now(), duration: task.LeaseDuration}
			case queue.StateRetryPending:
				retries.start(queue.TimerEffect{Kind: queue.TimerStartRetry, EntryID: task.ID, Generation: task.Generation, RetryGeneration: task.RetryGeneration, Duration: task.RetryDelay}, started, true)
			case queue.StateDLQ:
				if !task.RedriveEligible && len(cooldownWaits) < maxTimerEntries {
					key := queue.WaitKey{Kind: queue.WaitRedriveCooldown, EntryID: task.ID, Generation: task.Generation, OriginPosition: task.DLQPosition}
					cooldownWaits = append(cooldownWaits, queue.WaitRequirement{Key: key, Duration: task.Policy.RedriveCooldown})
				}
			}
			if len(active) > maxTimerEntries {
				return errTimerCapacity
			}
			return nil
		}); err != nil {
			return err
		}
	}
	cooldowns := boundedCooldownWindow(cooldownWaits)
	for _, timer := range active {
		if timer.started < 0 || timer.duration < 0 {
			return errors.New("timer时钟或冻结时长非法")
		}
	}
	cooldownObserver, err := queue.NewWaitObserver(e.scope.OwnerGroupUID, session)
	if err != nil {
		return err
	}
	observers := make(map[queue.RetentionKind]*queue.WaitObserver, 3)
	for _, kind := range []queue.RetentionKind{queue.RetentionTerminal, queue.RetentionAudit, queue.RetentionAction} {
		observer, err := queue.NewWaitObserver(e.scope.OwnerGroupUID, session)
		if err != nil {
			return err
		}
		observers[kind] = observer
	}
	var initialRetention queue.RetentionState
	if err := store.Read(func(view queue.ReadView) error {
		q := view.Queue()
		if q.QueueUID != e.scope.QueueUID || q.PartitionUID != e.scope.PartitionUID || q.OwnerGroupUID != e.scope.OwnerGroupUID {
			return errors.New("timer状态存储作用域不匹配")
		}
		if err := q.Validate(); err != nil {
			return err
		}
		initialRetention = view.Retention()
		return initialRetention.Validate()
	}); err != nil {
		return err
	}
	initialNow := e.clock.Now()
	if initialNow < 0 {
		return errors.New("timer单调时钟不能为负数")
	}
	initialCooldowns := make([]queue.WaitRequirement, 0, len(cooldowns))
	for _, wait := range cooldowns {
		initialCooldowns = append(initialCooldowns, wait)
	}
	if _, err := cooldownObserver.Observe(initialNow, initialCooldowns); err != nil {
		return err
	}
	for _, kind := range []queue.RetentionKind{queue.RetentionTerminal, queue.RetentionAudit, queue.RetentionAction} {
		var stream queue.StreamState
		switch kind {
		case queue.RetentionTerminal:
			stream = initialRetention.Terminal
		case queue.RetentionAudit:
			stream = initialRetention.Audit
		case queue.RetentionAction:
			stream = initialRetention.Action
		}
		candidates, err := store.RetentionWindow(kind, stream.PrunedThrough, maxTimerEntries)
		if err != nil {
			return err
		}
		waits := make([]queue.WaitRequirement, len(candidates))
		for i := range candidates {
			waits[i] = candidates[i].Requirement
		}
		if _, err := observers[kind].Observe(initialNow, waits); err != nil {
			return err
		}
	}
	e.term, e.session, e.store = term, session, store
	e.active, e.cooldowns = active, cooldowns
	e.retries = retries
	e.cooldownObserver, e.retentionObservers = cooldownObserver, observers
	e.cooldownScanKnown, e.cooldownScanStore = false, nil
	e.retentionSnapshot = nil
	return nil
}

// apply 仅在已提交状态事务之后调用；先在副本上完整验证，成功后一次替换内存状态。
func (e *timerEngine) apply(effects queue.Effects) error {
	if e == nil || e.term == 0 || e.session == 0 {
		return errors.New("timer尚未重建")
	}
	active := make(map[queue.EntryID]leaseTimer, len(e.active))
	for id, timer := range e.active {
		active[id] = timer
	}
	cooldowns := make(map[queue.WaitKey]queue.WaitRequirement, len(e.cooldowns))
	for key, wait := range e.cooldowns {
		cooldowns[key] = wait
	}
	now := e.clock.Now()
	if now < 0 {
		return errors.New("timer单调时钟不能为负数")
	}
	for _, effect := range effects.Timers {
		if effect.EntryID.PartitionUID != e.scope.PartitionUID {
			return errors.New("timer effect越过partition作用域")
		}
		if err := validateTimerEffect(effect); err != nil {
			return err
		}
		switch effect.Kind {
		case queue.TimerStartRetry, queue.TimerCancelRetry:
			continue
		case queue.TimerStartLease:
			if _, exists := active[effect.EntryID]; !exists && len(active) >= maxTimerEntries {
				return errTimerCapacity
			}
			timer := leaseTimer{generation: effect.Generation, token: effect.TokenHash, revision: effect.LeaseRevision, started: now, duration: effect.Duration}
			active[effect.EntryID] = timer
		case queue.TimerCancelLease:
			if timer, exists := active[effect.EntryID]; exists && timer.generation == effect.Generation && timer.token == effect.TokenHash && timer.revision == effect.LeaseRevision {
				delete(active, effect.EntryID)
			}
		case queue.TimerStartRedriveCooldown:
			key := queue.WaitKey{Kind: queue.WaitRedriveCooldown, EntryID: effect.EntryID, Generation: effect.Generation, OriginPosition: effect.OriginPosition}
			if _, exists := cooldowns[key]; exists || len(cooldowns) < maxTimerEntries {
				cooldowns[key] = queue.WaitRequirement{Key: key, Duration: effect.Duration}
			}
		case queue.TimerCancelRedriveCooldown:
			delete(cooldowns, queue.WaitKey{Kind: queue.WaitRedriveCooldown, EntryID: effect.EntryID, Generation: effect.Generation, OriginPosition: effect.OriginPosition})
		default:
			return errors.New("未知timer effect")
		}
	}
	waits := make([]queue.WaitRequirement, 0, len(cooldowns))
	for _, wait := range cooldowns {
		waits = append(waits, wait)
	}
	if _, err := e.cooldownObserver.Observe(now, waits); err != nil {
		return err
	}
	for _, effect := range effects.Timers {
		switch effect.Kind {
		case queue.TimerStartRetry:
			e.retries.start(effect, now, false)
		case queue.TimerCancelRetry:
			timer := e.retries.timers[effect.EntryID]
			if timer != nil && timer.effect.Generation == effect.Generation && timer.effect.RetryGeneration == effect.RetryGeneration {
				e.retries.remove(timer)
			}
		}
	}
	e.active, e.cooldowns = active, cooldowns
	return nil
}

func validateTimerEffect(effect queue.TimerEffect) error {
	if err := effect.EntryID.Validate(); err != nil || effect.EntryID.PartitionUID == "" || effect.Duration < 0 {
		return errors.New("timer effect身份或时长无效")
	}
	switch effect.Kind {
	case queue.TimerStartLease:
		if effect.LeaseRevision == 0 || effect.Duration <= 0 {
			return errors.New("租约timer围栏无效")
		}
	case queue.TimerStartRetry:
		if effect.RetryGeneration == 0 {
			return errors.New("重试timer围栏无效")
		}
	case queue.TimerCancelLease:
		if effect.LeaseRevision == 0 {
			return errors.New("租约timer取消围栏无效")
		}
	case queue.TimerCancelRetry:
		if effect.RetryGeneration == 0 {
			return errors.New("重试timer取消围栏无效")
		}
	case queue.TimerStartRedriveCooldown, queue.TimerCancelRedriveCooldown:
		if effect.OriginPosition.Validate() != nil {
			return errors.New("冷却timer来源位置无效")
		}
	}
	return nil
}

func (e *timerEngine) leaseCount() uint64 {
	if e == nil {
		return 0
	}
	return uint64(len(e.active))
}

func (e *timerEngine) count() uint64 {
	if e == nil {
		return 0
	}
	return uint64(len(e.active) + len(e.retries.timers))
}

// due 只构造候选命令，不修改队列事实；未被提交效果替换的到期命令会稳定重复返回。
func (e *timerEngine) due(term, session uint64) ([]queue.Command, error) {
	if e == nil || term == 0 || session == 0 || term != e.term || session != e.session || e.store == nil {
		return nil, errors.New("timer term/session 已过期或尚未重建")
	}
	now := e.clock.Now()
	if now < 0 {
		return nil, errors.New("timer单调时钟不能为负数")
	}
	if err := e.retries.refill(e.store, now); err != nil {
		return nil, err
	}
	commands := make([]queue.Command, 0)
	ids := make([]queue.EntryID, 0)
	for id, timer := range e.active {
		if now >= timer.started && now-timer.started >= timer.duration {
			ids = append(ids, id)
		}
	}
	for id, timer := range e.retries.timers {
		if uint64(now) >= timer.deadline {
			ids = append(ids, id)
		}
	}
	sort.Slice(ids, func(i, j int) bool { return entryIDLess(ids[i], ids[j]) })
	for _, id := range ids {
		if retry := e.retries.timers[id]; retry != nil {
			effect := retry.effect
			var current queue.TaskRecord
			found := false
			if err := e.store.Read(func(view queue.ReadView) error { current, found = view.Task(id); return nil }); err != nil {
				return nil, err
			}
			if !found || current.State != queue.StateRetryPending || current.Generation != effect.Generation || current.RetryGeneration != effect.RetryGeneration {
				continue
			}
			commands = append(commands, queue.Command{Kind: queue.CmdRetryReady, QueueUID: e.scope.QueueUID, PartitionUID: e.scope.PartitionUID, EntryID: id, Generation: effect.Generation, RetryReady: &queue.RetryReadyInput{ExpectedRetryGeneration: effect.RetryGeneration}})
			continue
		}
		timer := e.active[id]
		if timer.command == nil {
			var current queue.TaskRecord
			found := false
			if err := e.store.Read(func(view queue.ReadView) error { current, found = view.Task(id); return nil }); err != nil {
				return nil, err
			}
			if !found || current.State != queue.StateLeased || current.Generation != timer.generation || !current.HasActiveToken || current.ActiveTokenHash != timer.token || current.LeaseRevision != timer.revision {
				continue
			}
			input := &queue.ExpireInput{TokenHash: timer.token, ExpectedRevision: timer.revision}
			if current.DeliveryCount < current.Policy.MaxDeliveryAttempts {
				delay, err := randomRetryDelay(current.Policy, current.DeliveryCount)
				if err != nil {
					return nil, err
				}
				input.RetryDelay = delay
				input.NextRetryGeneration = current.RetryGeneration + 1
				if input.NextRetryGeneration == 0 {
					return nil, errors.New("retry generation溢出")
				}
			}
			timer.command = &queue.Command{Kind: queue.CmdExpire, QueueUID: e.scope.QueueUID, PartitionUID: e.scope.PartitionUID, EntryID: id, Generation: timer.generation, Expire: input}
			e.active[id] = timer
		}
		commands = append(commands, cloneCommand(*timer.command))
	}
	cooldownCommands, err := e.dueCooldowns(now)
	if err != nil {
		return nil, err
	}
	commands = append(commands, cooldownCommands...)
	retentionCommands, err := e.dueRetention(now)
	if err != nil {
		return nil, err
	}
	commands = append(commands, retentionCommands...)
	return commands, nil
}

func cloneCommand(command queue.Command) queue.Command {
	if command.Expire != nil {
		input := *command.Expire
		command.Expire = &input
	}
	if command.RetryReady != nil {
		input := *command.RetryReady
		command.RetryReady = &input
	}
	if command.Eligible != nil {
		input := *command.Eligible
		command.Eligible = &input
	}
	if command.Prune != nil {
		input := *command.Prune
		command.Prune = &input
	}
	return command
}

func randomRetryDelay(policy queue.TaskPolicySnapshot, deliveryCount uint32) (time.Duration, error) {
	cap, err := retryCap(policy, deliveryCount)
	if err != nil {
		return 0, err
	}
	half := cap / 2
	if half == 0 {
		return 0, nil
	}
	sample, err := rand.Int(rand.Reader, big.NewInt(int64(half)))
	if err != nil {
		return 0, err
	}
	return retryDelay(policy, deliveryCount, uint64(sample.Int64()))
}

func retryDelay(policy queue.TaskPolicySnapshot, deliveryCount uint32, sample uint64) (time.Duration, error) {
	cap, err := retryCap(policy, deliveryCount)
	if err != nil {
		return 0, err
	}
	half := cap / 2
	if half == 0 {
		if sample != 0 {
			return 0, errors.New("half为零时sample必须为零")
		}
		return 0, nil
	}
	if sample >= uint64(half) {
		return 0, errors.New("retry sample超出均匀半区间")
	}
	return half + time.Duration(sample), nil
}

func retryCap(policy queue.TaskPolicySnapshot, deliveryCount uint32) (time.Duration, error) {
	if err := policy.Validate(); err != nil {
		return 0, err
	}
	if deliveryCount == 0 || deliveryCount > policy.MaxDeliveryAttempts {
		return 0, errors.New("deliveryCount超出冻结策略")
	}
	cap := policy.RetryBaseDelay
	if policy.RetryMultiplier == 1 {
		return cap, nil
	}
	for n := uint32(1); n < deliveryCount; n++ {
		if cap >= policy.RetryMaxDelay || cap > time.Duration(math.MaxInt64)/time.Duration(policy.RetryMultiplier) {
			cap = policy.RetryMaxDelay
			break
		}
		cap *= time.Duration(policy.RetryMultiplier)
		if cap >= policy.RetryMaxDelay {
			cap = policy.RetryMaxDelay
			break
		}
	}
	return cap, nil
}

func (e *timerEngine) dueCooldowns(now time.Duration) ([]queue.Command, error) {
	meta, counts, err := e.store.CommittedView()
	if err != nil {
		e.cooldownScanKnown = false
		return nil, err
	}
	refreshed := !e.cooldownScanKnown || e.cooldownScanStore != e.store || e.cooldownScanIndex != meta.AppliedIndex
	if refreshed {
		e.cooldownScanKnown = false
		var allWaits []queue.WaitRequirement
		if counts.DLQ != 0 {
			if err := e.store.VisitTasks(func(task queue.TaskRecord, _ storage.BodyRef) error {
				// VisitTasks按大端位置键递增；只保留最老的4096条作为确定窗口。
				if task.State == queue.StateDLQ && !task.RedriveEligible && len(allWaits) < maxTimerEntries {
					key := queue.WaitKey{Kind: queue.WaitRedriveCooldown, EntryID: task.ID, Generation: task.Generation, OriginPosition: task.DLQPosition}
					allWaits = append(allWaits, queue.WaitRequirement{Key: key, Duration: task.Policy.RedriveCooldown})
				}
				return nil
			}); err != nil {
				return nil, err
			}
		}
		current, _, err := e.store.CommittedView()
		if err != nil {
			return nil, err
		}
		// 正常owner内应用与轮询串行；若受信接缝产生并发提交，丢弃扫描并下次刷新。
		if current.AppliedIndex != meta.AppliedIndex {
			return nil, nil
		}
		e.cooldowns = boundedCooldownWindow(allWaits)
	}
	waits := make([]queue.WaitRequirement, 0, len(e.cooldowns))
	for _, wait := range e.cooldowns {
		waits = append(waits, wait)
	}
	ready, err := e.cooldownObserver.Observe(now, waits)
	if err != nil {
		return nil, err
	}
	if refreshed {
		e.cooldownScanIndex, e.cooldownScanStore, e.cooldownScanKnown = meta.AppliedIndex, e.store, true
	}
	if len(ready.Ready) == 0 {
		return nil, nil
	}
	readySet := make(map[queue.WaitKey]struct{}, len(ready.Ready))
	for _, key := range ready.Ready {
		readySet[key] = struct{}{}
	}
	commands := make([]queue.Command, 0)
	err = e.store.Read(func(view queue.ReadView) error {
		q := view.Queue()
		keys := make([]queue.WaitKey, 0, len(readySet))
		for key := range readySet {
			keys = append(keys, key)
		}
		sort.Slice(keys, func(i, j int) bool { return waitKeyLess(keys[i], keys[j]) })
		for _, key := range keys {
			task, ok := view.Task(key.EntryID)
			if !ok {
				continue
			}
			command, selected, err := queue.SelectRedriveEligible(q, task, ready, e.session)
			if err != nil {
				return err
			}
			if selected {
				commands = append(commands, command)
			}
		}
		return nil
	})
	return commands, err
}

func boundedCooldownWindow(waits []queue.WaitRequirement) map[queue.WaitKey]queue.WaitRequirement {
	sort.Slice(waits, func(i, j int) bool { return entryIDLess(waits[i].Key.EntryID, waits[j].Key.EntryID) })
	if len(waits) > maxTimerEntries {
		waits = waits[:maxTimerEntries]
	}
	window := make(map[queue.WaitKey]queue.WaitRequirement, len(waits))
	for _, wait := range waits {
		window[wait.Key] = wait
	}
	return window
}

func entryIDLess(a, b queue.EntryID) bool {
	if c := a.Position.Compare(b.Position); c != 0 {
		return c < 0
	}
	return a.PartitionUID < b.PartitionUID
}

func waitKeyLess(a, b queue.WaitKey) bool {
	if a.Kind != b.Kind {
		return a.Kind < b.Kind
	}
	if a.Sequence != b.Sequence {
		return a.Sequence < b.Sequence
	}
	if a.EntryID != b.EntryID {
		return entryIDLess(a.EntryID, b.EntryID)
	}
	if c := a.OriginPosition.Compare(b.OriginPosition); c != 0 {
		return c < 0
	}
	return a.Generation < b.Generation
}

func (e *timerEngine) dueRetention(now time.Duration) ([]queue.Command, error) {
	commands := make([]queue.Command, 0, 3)
	store := e.store
	meta, _, err := store.CommittedView()
	if err != nil {
		e.retentionSnapshot = nil
		return nil, err
	}
	snapshot := e.retentionSnapshot
	if snapshot == nil || snapshot.store != store || snapshot.applied != meta.AppliedIndex {
		previous := snapshot
		if previous != nil && (previous.store != store || previous.applied > meta.AppliedIndex) {
			previous = nil
		}
		e.retentionSnapshot = nil
		snapshot = &retentionTimerSnapshot{store: store, applied: meta.AppliedIndex, windows: make(map[queue.RetentionKind][]queue.RetentionCandidate, 3)}
		if err := store.Read(func(view queue.ReadView) error {
			q := view.Queue()
			snapshot.ownerState = q.OwnerState
			snapshot.state = view.Retention()
			if q.QueueUID != e.scope.QueueUID || q.PartitionUID != e.scope.PartitionUID || q.OwnerGroupUID != e.scope.OwnerGroupUID || snapshot.state.OwnerGroupUID != e.scope.OwnerGroupUID {
				return errors.New("保留期窗口越过owner作用域")
			}
			return snapshot.state.Validate()
		}); err != nil {
			return nil, err
		}
		for _, kind := range []queue.RetentionKind{queue.RetentionTerminal, queue.RetentionAudit, queue.RetentionAction} {
			stream := retentionTimerStream(snapshot.state, kind)
			candidates, err := refreshRetentionWindow(store, kind, stream, previous)
			if err != nil {
				return nil, err
			}
			snapshot.windows[kind] = candidates
		}
		current, _, err := store.CommittedView()
		if err != nil {
			return nil, err
		}
		// 三个窗口与元数据必须属于同一提交前缀；变化后下次重查，不推进等待观察。
		if e.store != store || current.AppliedIndex != meta.AppliedIndex {
			return nil, nil
		}
	}
	// 仅复用同提交前缀的有界候选；每次仍推进单调等待并重新选择命令。
	for _, kind := range []queue.RetentionKind{queue.RetentionTerminal, queue.RetentionAudit, queue.RetentionAction} {
		stream := retentionTimerStream(snapshot.state, kind)
		candidates := snapshot.windows[kind]
		waits := make([]queue.WaitRequirement, len(candidates))
		for i := range candidates {
			waits[i] = candidates[i].Requirement
		}
		ready, err := e.retentionObservers[kind].Observe(now, waits)
		if err != nil {
			return nil, err
		}
		if kind == queue.RetentionAction && snapshot.ownerState == queue.OwnerActive {
			continue
		}
		input, selected, err := queue.SelectPrunePrefix(e.scope.OwnerGroupUID, e.session, kind, stream, candidates, ready, 1024)
		if err != nil {
			return nil, err
		}
		if selected {
			commandKind := queue.CmdPruneTerminalReceipts
			if kind == queue.RetentionAudit {
				commandKind = queue.CmdPruneAuditRecords
			} else if kind == queue.RetentionAction {
				commandKind = queue.CmdPruneAdminActions
			}
			commands = append(commands, queue.Command{Kind: commandKind, QueueUID: e.scope.QueueUID, PartitionUID: e.scope.PartitionUID, Prune: &input})
		}
	}
	e.retentionSnapshot = snapshot
	return commands, nil
}

func refreshRetentionWindow(store *storage.StateStore, kind queue.RetentionKind, stream queue.StreamState, previous *retentionTimerSnapshot) ([]queue.RetentionCandidate, error) {
	after := stream.PrunedThrough
	var prefix []queue.RetentionCandidate
	if previous != nil {
		old := retentionTimerStream(previous.state, kind)
		if old.PrunedThrough <= stream.PrunedThrough && old.LastSequence <= stream.LastSequence {
			// 已验证的回执在同一存储中只会追加或清理前缀。
			cached := previous.windows[kind]
			first := sort.Search(len(cached), func(i int) bool { return cached[i].Sequence > after })
			prefix = cached[first:]
			if len(prefix) != 0 {
				after = prefix[len(prefix)-1].Sequence
			}
		}
	}
	remaining := maxTimerEntries - len(prefix)
	if remaining == 0 {
		return prefix, nil
	}
	tail, err := store.RetentionWindow(kind, after, uint32(remaining))
	if err != nil {
		return nil, err
	}
	return append(prefix, tail...), nil
}

func retentionTimerStream(state queue.RetentionState, kind queue.RetentionKind) queue.StreamState {
	switch kind {
	case queue.RetentionTerminal:
		return state.Terminal
	case queue.RetentionAudit:
		return state.Audit
	default:
		return state.Action
	}
}
