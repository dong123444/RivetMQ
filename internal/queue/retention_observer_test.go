package queue

import (
	"reflect"
	"testing"
	"time"
)

func retentionWait(kind WaitKind, sequence RetentionSequence, index uint64, duration time.Duration) WaitRequirement {
	return WaitRequirement{
		Key:      WaitKey{Kind: kind, Sequence: sequence, OriginPosition: Position{Index: index}},
		Duration: duration,
	}
}

func cooldownWait(index uint64, generation uint64, duration time.Duration) WaitRequirement {
	return WaitRequirement{
		Key: WaitKey{
			Kind:       WaitRedriveCooldown,
			EntryID:    EntryID{PartitionUID: "partition-a", Position: Position{Index: index}},
			Generation: generation, OriginPosition: Position{Index: index + 1},
		},
		Duration: duration,
	}
}

func TestNewWaitObserverRequiresOwnerAndSession(t *testing.T) {
	for _, tt := range []struct {
		owner   OwnerGroupUID
		session uint64
	}{{owner: "", session: 1}, {owner: "owner-a", session: 0}} {
		if observer, err := NewWaitObserver(tt.owner, tt.session); err == nil || observer != nil {
			t.Fatalf("非法 owner/session 应拒绝创建：owner=%q session=%d observer=%+v err=%v", tt.owner, tt.session, observer, err)
		}
	}
}

func TestWaitResetStartsFullPeriod(t *testing.T) {
	o, err := NewWaitObserver("owner-a", 1)
	if err != nil {
		t.Fatal(err)
	}
	waits := []WaitRequirement{retentionWait(WaitAudit, 1, 2, 10*time.Minute)}
	if r, err := o.Observe(0, waits); err != nil || len(r.Ready) != 0 {
		t.Fatalf("首次观察提前到期：readiness=%+v err=%v", r, err)
	}
	if r, err := o.Observe(9*time.Minute, waits); err != nil || len(r.Ready) != 0 {
		t.Fatalf("未满周期提前到期：readiness=%+v err=%v", r, err)
	}
	if err := o.ResetSession(2); err != nil {
		t.Fatal(err)
	}
	if r, err := o.Observe(9*time.Minute, waits); err != nil || len(r.Ready) != 0 {
		t.Fatalf("新 session 沿用了旧等待：readiness=%+v err=%v", r, err)
	}
	if r, err := o.Observe(19*time.Minute, waits); err != nil || len(r.Ready) != 1 {
		t.Fatalf("新 session 完整等待未到期：readiness=%+v err=%v", r, err)
	}
}

func TestWaitObserverValidationIsAtomic(t *testing.T) {
	valid := retentionWait(WaitAudit, 1, 1, time.Second)
	tests := []struct {
		name  string
		tick  time.Duration
		waits []WaitRequirement
	}{
		{name: "negative tick", tick: -1, waits: []WaitRequirement{valid}},
		{name: "duplicate key", tick: time.Second, waits: []WaitRequirement{valid, valid}},
		{name: "changed frozen duration", tick: time.Second, waits: []WaitRequirement{retentionWait(WaitAudit, 1, 1, 2*time.Second)}},
		{name: "invalid retention sequence", tick: time.Second, waits: []WaitRequirement{{Key: WaitKey{Kind: WaitAudit, OriginPosition: Position{Index: 1}}, Duration: time.Second}}},
		{name: "invalid cooldown entry id", tick: time.Second, waits: []WaitRequirement{{Key: WaitKey{Kind: WaitRedriveCooldown, EntryID: EntryID{Position: Position{Index: 1}}, OriginPosition: Position{Index: 2}}, Duration: time.Second}}},
		{name: "invalid retention duration", tick: time.Second, waits: []WaitRequirement{retentionWait(WaitTerminal, 2, 2, 0)}},
		{name: "late invalid field", tick: time.Second, waits: []WaitRequirement{retentionWait(WaitAudit, 2, 2, time.Second), {Key: WaitKey{Kind: WaitAction, Sequence: 3, OriginPosition: Position{Index: 0}}, Duration: time.Second}}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			o, err := NewWaitObserver("owner-a", 1)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := o.Observe(0, []WaitRequirement{valid}); err != nil {
				t.Fatal(err)
			}
			starts := cloneStarts(o.starts)
			durations := cloneDurations(o.durations)
			lastTick, hasTick := o.lastTick, o.hasTick
			if _, err := o.Observe(tt.tick, tt.waits); err == nil {
				t.Fatal("非法 Observe 应返回错误")
			}
			if !reflect.DeepEqual(starts, o.starts) || !reflect.DeepEqual(durations, o.durations) || lastTick != o.lastTick || hasTick != o.hasTick {
				t.Fatal("失败的 Observe 部分改变了观察器状态")
			}
		})
	}
}

func TestWaitObserverTickAndSessionValidation(t *testing.T) {
	o, err := NewWaitObserver("owner-a", 1)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := o.Observe(time.Second, nil); err != nil {
		t.Fatal(err)
	}
	beforeStarts, beforeDurations := cloneStarts(o.starts), cloneDurations(o.durations)
	if _, err := o.Observe(time.Second-time.Nanosecond, nil); err == nil {
		t.Fatal("tick 倒退应失败")
	}
	if err := o.ResetSession(1); err == nil {
		t.Fatal("相同 session 应拒绝重置")
	}
	if !reflect.DeepEqual(beforeStarts, o.starts) || !reflect.DeepEqual(beforeDurations, o.durations) || o.session != 1 || !o.hasTick || o.lastTick != time.Second {
		t.Fatal("失败的 tick/session 操作改变了观察器")
	}
	if err := o.ResetSession(2); err != nil {
		t.Fatal(err)
	}
	if o.hasTick || len(o.starts) != 0 || len(o.durations) != 0 {
		t.Fatal("session 重置没有清除等待和 tick 状态")
	}
}

func TestWaitObserverWindowRemovalAndReappearance(t *testing.T) {
	o, err := NewWaitObserver("owner-a", 1)
	if err != nil {
		t.Fatal(err)
	}
	w := retentionWait(WaitAudit, 1, 1, 10*time.Second)
	if _, err := o.Observe(0, []WaitRequirement{w}); err != nil {
		t.Fatal(err)
	}
	if _, err := o.Observe(5*time.Second, nil); err != nil {
		t.Fatal(err)
	}
	if len(o.starts) != 0 || len(o.durations) != 0 {
		t.Fatal("输入窗口遗漏的 key 未被移除")
	}
	if r, err := o.Observe(5*time.Second, []WaitRequirement{w}); err != nil || len(r.Ready) != 0 {
		t.Fatalf("重现的 key 未从当前 tick 重等：readiness=%+v err=%v", r, err)
	}
	if r, err := o.Observe(15*time.Second, []WaitRequirement{w}); err != nil || len(r.Ready) != 1 {
		t.Fatalf("重现后的完整周期未到期：readiness=%+v err=%v", r, err)
	}
}

func TestWaitObserverCapacityAndZeroCooldown(t *testing.T) {
	o, err := NewWaitObserver("owner-a", 1)
	if err != nil {
		t.Fatal(err)
	}
	waits := make([]WaitRequirement, 4097)
	for i := range waits {
		waits[i] = cooldownWait(uint64(i+1), 1, 0)
	}
	if _, err := o.Observe(0, waits[:4096]); err != nil {
		t.Fatal(err)
	}
	starts, durations := cloneStarts(o.starts), cloneDurations(o.durations)
	lastTick, hasTick := o.lastTick, o.hasTick
	if _, err := o.Observe(time.Second, waits); err == nil {
		t.Fatal("4097 个 key 应显式失败")
	}
	if !reflect.DeepEqual(starts, o.starts) || !reflect.DeepEqual(durations, o.durations) || lastTick != o.lastTick || hasTick != o.hasTick {
		t.Fatal("超容量 Observe 部分改变了观察器")
	}
	if r, err := o.Observe(0, waits[:1]); err != nil || len(r.Ready) != 1 {
		t.Fatalf("零时长冷却应在首次 tick 到期：readiness=%+v err=%v", r, err)
	}
}

func TestWaitObserverAcceptsGenerationZeroCooldown(t *testing.T) {
	o, err := NewWaitObserver("owner-a", 1)
	if err != nil {
		t.Fatal(err)
	}
	wait := cooldownWait(1, 0, time.Second)
	if r, err := o.Observe(0, []WaitRequirement{wait}); err != nil || len(r.Ready) != 0 {
		t.Fatalf("generation 0 的首次冷却观察应开始等待：readiness=%+v err=%v", r, err)
	}
	if r, err := o.Observe(time.Second, []WaitRequirement{wait}); err != nil || len(r.Ready) != 1 {
		t.Fatalf("generation 0 冷却满期后应 ready：readiness=%+v err=%v", r, err)
	}
}

func TestWaitObserverReadyOrderAndOutputCopy(t *testing.T) {
	o, err := NewWaitObserver("owner-a", 1)
	if err != nil {
		t.Fatal(err)
	}
	waits := []WaitRequirement{
		retentionWait(WaitAction, 2, 4, time.Second),
		cooldownWait(3, 1, time.Second),
		retentionWait(WaitAudit, 1, 3, time.Second),
		retentionWait(WaitTerminal, 2, 2, time.Second),
	}
	if _, err := o.Observe(0, waits); err != nil {
		t.Fatal(err)
	}
	r, err := o.Observe(time.Second, waits)
	if err != nil {
		t.Fatal(err)
	}
	want := []WaitKey{waits[1].Key, waits[3].Key, waits[2].Key, waits[0].Key}
	if !reflect.DeepEqual(r.Ready, want) {
		t.Fatalf("ready 顺序不稳定或错误：got=%+v want=%+v", r.Ready, want)
	}
	r.Ready[0] = WaitKey{}
	if o.starts[waits[1].Key] != 0 {
		t.Fatal("修改 readiness 输出影响了观察器")
	}
}

func cloneStarts(in map[WaitKey]time.Duration) map[WaitKey]time.Duration {
	out := make(map[WaitKey]time.Duration, len(in))
	for key, value := range in {
		out[key] = value
	}
	return out
}

func cloneDurations(in map[WaitKey]time.Duration) map[WaitKey]time.Duration {
	out := make(map[WaitKey]time.Duration, len(in))
	for key, value := range in {
		out[key] = value
	}
	return out
}
