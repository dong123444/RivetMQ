package queue

import (
	"errors"
	"sort"
	"time"
)

type WaitKind string

const (
	WaitRedriveCooldown WaitKind = "REDRIVE_COOLDOWN"
	WaitTerminal        WaitKind = "TERMINAL"
	WaitAudit           WaitKind = "AUDIT"
	WaitAction          WaitKind = "ACTION"
)

type WaitKey struct {
	Kind           WaitKind
	Sequence       RetentionSequence
	EntryID        EntryID
	Generation     uint64
	OriginPosition Position
}

type WaitRequirement struct {
	Key      WaitKey
	Duration time.Duration
}

type WaitReadiness struct {
	OwnerGroupUID OwnerGroupUID
	SessionID     uint64
	Ready         []WaitKey
}

type RetentionCandidate struct {
	Sequence    RetentionSequence
	Requirement WaitRequirement
}

type WaitObserver struct {
	owner     OwnerGroupUID
	session   uint64
	hasTick   bool
	lastTick  time.Duration
	starts    map[WaitKey]time.Duration
	durations map[WaitKey]time.Duration
}

func NewWaitObserver(owner OwnerGroupUID, session uint64) (*WaitObserver, error) {
	if owner == "" || session == 0 {
		return nil, errors.New("等待观察器的作用域和 session 必须有效")
	}
	return &WaitObserver{owner: owner, session: session, starts: make(map[WaitKey]time.Duration), durations: make(map[WaitKey]time.Duration)}, nil
}

func (o *WaitObserver) ResetSession(session uint64) error {
	if o == nil || o.owner == "" || o.session == 0 {
		return errors.New("等待观察器状态非法")
	}
	if session <= o.session {
		return errors.New("新 session 必须大于当前 session")
	}
	o.session = session
	o.hasTick = false
	o.lastTick = 0
	o.starts = make(map[WaitKey]time.Duration)
	o.durations = make(map[WaitKey]time.Duration)
	return nil
}

func (o *WaitObserver) Observe(tick time.Duration, waits []WaitRequirement) (WaitReadiness, error) {
	if o == nil || o.owner == "" || o.session == 0 || o.starts == nil || o.durations == nil {
		return WaitReadiness{}, errors.New("等待观察器状态非法")
	}
	if tick < 0 {
		return WaitReadiness{}, errors.New("观察 tick 不能为负数")
	}
	if o.hasTick && tick < o.lastTick {
		return WaitReadiness{}, errors.New("观察 tick 不能倒退")
	}
	if len(waits) > 4096 {
		return WaitReadiness{}, errors.New("等待 key 数量超过 4096")
	}

	// 先在局部构造完整的新窗口；任何校验失败都不触碰观察器现有状态。
	starts := make(map[WaitKey]time.Duration, len(waits))
	durations := make(map[WaitKey]time.Duration, len(waits))
	seen := make(map[WaitKey]struct{}, len(waits))
	for _, wait := range waits {
		if err := validateWaitRequirement(wait); err != nil {
			return WaitReadiness{}, err
		}
		if _, exists := seen[wait.Key]; exists {
			return WaitReadiness{}, errors.New("等待输入包含重复 key")
		}
		seen[wait.Key] = struct{}{}
		if frozen, exists := o.durations[wait.Key]; exists && frozen != wait.Duration {
			return WaitReadiness{}, errors.New("等待 key 的冻结时长不能改变")
		}
		start, exists := o.starts[wait.Key]
		if !exists {
			start = tick
		}
		starts[wait.Key] = start
		durations[wait.Key] = wait.Duration
	}

	ready := make([]WaitKey, 0, len(waits))
	for _, wait := range waits {
		if tick-starts[wait.Key] >= wait.Duration {
			ready = append(ready, wait.Key)
		}
	}
	sort.Slice(ready, func(i, j int) bool { return waitKeyLess(ready[i], ready[j]) })
	o.starts = starts
	o.durations = durations
	o.lastTick = tick
	o.hasTick = true
	return WaitReadiness{OwnerGroupUID: o.owner, SessionID: o.session, Ready: append([]WaitKey(nil), ready...)}, nil
}

func validateWaitRequirement(wait WaitRequirement) error {
	if err := wait.Key.OriginPosition.Validate(); err != nil {
		return errors.New("等待 key 缺少合法来源位置")
	}
	switch wait.Key.Kind {
	case WaitRedriveCooldown:
		if wait.Key.Sequence != 0 || wait.Duration < 0 {
			return errors.New("冷却等待 key 或时长非法")
		}
		if err := wait.Key.EntryID.Validate(); err != nil {
			return errors.New("冷却等待缺少合法 EntryID")
		}
	case WaitTerminal, WaitAudit, WaitAction:
		if wait.Key.Sequence == 0 || wait.Key.EntryID != (EntryID{}) || wait.Key.Generation != 0 || wait.Duration <= 0 {
			return errors.New("保留流等待 key 或时长非法")
		}
	default:
		return errors.New("未知等待类型")
	}
	return nil
}

func waitKeyLess(a, b WaitKey) bool {
	if a.Kind != b.Kind {
		return waitKindOrder(a.Kind) < waitKindOrder(b.Kind)
	}
	if a.Sequence != b.Sequence {
		return a.Sequence < b.Sequence
	}
	if c := a.EntryID.Position.Compare(b.EntryID.Position); c != 0 {
		return c < 0
	}
	if a.EntryID.PartitionUID != b.EntryID.PartitionUID {
		return a.EntryID.PartitionUID < b.EntryID.PartitionUID
	}
	if c := a.OriginPosition.Compare(b.OriginPosition); c != 0 {
		return c < 0
	}
	return a.Generation < b.Generation
}

func waitKindOrder(kind WaitKind) int {
	switch kind {
	case WaitRedriveCooldown:
		return 0
	case WaitTerminal:
		return 1
	case WaitAudit:
		return 2
	case WaitAction:
		return 3
	default:
		return 4
	}
}
