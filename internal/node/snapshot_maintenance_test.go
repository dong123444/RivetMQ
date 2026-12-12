package node

import (
	"path/filepath"
	"testing"
	"time"

	"github.com/dong123444/RivetMQ/internal/logcodec"
	"github.com/dong123444/RivetMQ/internal/metastore"
	"github.com/dong123444/RivetMQ/internal/partition"
	"github.com/dong123444/RivetMQ/internal/storage"
)

func TestSnapshotMaintenanceSingleHostSlots(t *testing.T) {
	o := Options{DevelopmentSingleHost: true, MetaPeers: []metastore.Peer{
		{NodeUID: "z", ReplicaID: 7}, {NodeUID: "a", ReplicaID: 13}, {NodeUID: "b", ReplicaID: 20},
	}}
	for i, p := range o.MetaPeers {
		o.NodeUID = p.NodeUID
		if rank, slots := snapshotHostSlot(o); rank != int64(i) || slots != 3 {
			t.Fatalf("本机顺序必须按静态成员排列: rank=%d slots=%d", rank, slots)
		}
	}
	o.NodeUID = "data"
	if _, slots := snapshotHostSlot(o); slots != 1 {
		t.Fatal("数据专用节点不应等待不存在的成员时隙")
	}
	o.NodeUID, o.DevelopmentSingleHost = "a", false
	if _, slots := snapshotHostSlot(o); slots != 1 {
		t.Fatal("分机部署不应限制维护频率")
	}
}

func TestSnapshotMaintenanceTurnOrder(t *testing.T) {
	group := func(scope logcodec.Scope) *managedGroup {
		return &managedGroup{plan: partitionPlan{scope: scope}}
	}
	a := group(logcodec.Scope{QueueUID: "a", PartitionUID: "1"})
	b := group(logcodec.Scope{QueueUID: "a", PartitionUID: "2"})
	c := group(logcodec.Scope{QueueUID: "b", PartitionUID: "1"})
	cursor := 0
	for i, want := range []*managedGroup{a, b, c, a} {
		groups := []*managedGroup{c, b, a}
		start := snapshotTurnStart(groups, &cursor)
		if groups[start] != want {
			t.Fatalf("分区未轮转: i=%d start=%d", i, start)
		}
		cursor = start + 1
	}
	cursor = 3
	if snapshotTurnStart(nil, &cursor) != 0 || snapshotTurnStart([]*managedGroup{a}, &cursor) != 0 {
		t.Fatal("移除分区后应安全回绕")
	}
}

func TestSnapshotMaintenanceWarmupAndOngoingProposals(t *testing.T) {
	r := &Runtime{snapshotLastTick: make(map[logcodec.Scope]snapshotTickState)}
	scope := logcodec.Scope{QueueUID: "q", PartitionUID: "p"}
	s := partition.Status{Enabled: true, Leader: true, Ready: true, Applied: 100, Commit: 100, PersistedIndex: 120, PendingProposals: 8}
	ready := func() bool {
		ok, _ := r.snapshotTickReady(scope, s, true)
		return ok
	}
	if ready() {
		t.Fatal("首次观察不得维护")
	}
	s.Applied, s.Commit = 101, 101
	if !ready() {
		t.Fatal("持续写入且有在途提议不应阻塞快照")
	}
	for _, change := range []func(){
		func() { s.Term++ },
		func() { s.Epoch++ },
		func() { s.RunID[0]++ },
		func() { s.Leader, s.Ready, s.FollowingLeader = false, false, true },
	} {
		change()
		if ready() || !ready() {
			t.Fatal("副本变更后必须重新观察两轮")
		}
	}
	s.Commit++
	if ready() {
		t.Fatal("尚在追赶的副本不应维护")
	}
	s.Applied++
	if ready() || !ready() {
		t.Fatal("恢复追平后须重新观察")
	}
}

func TestSnapshotMaintenanceWarnsOncePerDelayedAnchor(t *testing.T) {
	r := &Runtime{snapshotLastTick: make(map[logcodec.Scope]snapshotTickState)}
	scope := logcodec.Scope{QueueUID: "q", PartitionUID: "p"}
	s := partition.Status{Enabled: true, FollowingLeader: true, SnapshotWorkers: 1, Applied: 100, Commit: 100, PersistedIndex: 200}
	for _, anchor := range []uint64{80, 90} {
		s.SnapshotIndex = anchor
		for round := 1; round <= snapshotDelayWarningRounds+2; round++ {
			s.Applied++
			s.Commit++
			_, warn := r.snapshotTickReady(scope, s, snapshotBuildDue(s, 10))
			if warn != (round == snapshotDelayWarningRounds) {
				t.Fatalf("延迟告警次数不符：anchor=%d round=%d warn=%v", anchor, round, warn)
			}
		}
	}
}

// TestSnapshotMaintenanceBudgetProbe验证预算探测为软门控：nil预算放行；耗尽时返回false；
// 且探测本身不长期占用额度（可连续放行）。
func TestSnapshotMaintenanceBudgetProbe(t *testing.T) {
	r := &Runtime{}
	if !r.probeSnapshotCapacity() {
		t.Fatal("nil预算应默认放行")
	}
	r.snapshotBudget = partition.NewSnapshotBudget()
	for i := 0; i < 8; i++ {
		if !r.probeSnapshotCapacity() {
			t.Fatal("空闲预算下软探测应持续放行")
		}
	}
	// 占满节点预算后探测应失败，且不泄漏计数。
	first := r.snapshotBudget
	first.TryAcquire()
	first.TryAcquire()
	probe := r.probeSnapshotCapacity()
	if probe {
		t.Fatal("预算饱和时探测应失败")
	}
	if r.snapshotBudget.InFlight() != 2 {
		t.Fatalf("探测不应改变在途计数: %d", r.snapshotBudget.InFlight())
	}
	first.Release()
	first.Release()
	if !r.probeSnapshotCapacity() {
		t.Fatal("释放后探测应重新放行")
	}
}

// TestSnapshotMaintenanceDisabledByDefault验证开关为0时维护循环立即返回（不启动ticker）。
func TestSnapshotMaintenanceDisabledByDefault(t *testing.T) {
	r := &Runtime{}
	r.snapshotMaintenance() // interval/threshold为0应立即返回，不阻塞、不启动ticker
}

// 每两个节拍之间始终有新提交，维护必须持续推进并清理旧代。
func TestSnapshotMaintenanceProgressWithWrites(t *testing.T) {
	f := newNodeDataReadFixture(t)
	g := f.runtime.group(f.scope)
	initial, err := f.runtime.CreateSnapshot(f.ctx, f.scope)
	if err != nil {
		t.Fatal(err)
	}
	last := initial.Index
	for i := 0; i < 4; i++ {
		entry := publishNodeDataReadFixtureTask(t, f.ctx, f.runtime, f.session, f.scope, f.policy)
		f.runtime.runSnapshotMaintenancePass(1)
		s := g.runner.Status()
		if i == 0 {
			if s.SnapshotIndex != initial.Index {
				t.Fatal("冷启动首轮应仅观察")
			}
			continue
		}
		if s.SnapshotIndex <= last || s.SnapshotIndex < entry.Position.Index || !s.Enabled {
			t.Fatalf("持续写入下第 %d 轮未推进：last=%d status=%+v", i, last, s)
		}
		last = s.SnapshotIndex
	}
	dir := filepath.Join(partitionDirectoryForIdentity(f.runtime.options.DataDir, f.scope, g.plan.identity), "snapshots", "manifests")
	if files, err := filepath.Glob(filepath.Join(dir, "*.manifest")); err != nil || len(files) > 2 {
		t.Fatalf("持续写入下旧代未清理：files=%v err=%v", files, err)
	}
}

// 分区长时间没有新写入时，维护仍应分轮回收锚点以前的代际。
func TestIdleMaintenanceRetiresExistingBacklog(t *testing.T) {
	f := newNodeDataReadFixture(t)
	g := f.runtime.group(f.scope)
	dir := filepath.Join(partitionDirectoryForIdentity(f.runtime.options.DataDir, f.scope, g.plan.identity), "snapshots", "manifests")
	var anchor string
	for i := 0; i < snapshotRetirePerPass+2; i++ {
		publishNodeDataReadFixtureTask(t, f.ctx, f.runtime, f.session, f.scope, f.policy)
		manifest, err := f.runtime.CreateSnapshot(f.ctx, f.scope)
		if err != nil {
			t.Fatal(err)
		}
		key, err := storage.SnapshotLookupKey(f.scope, manifest.Index, manifest.Term, manifest.ConfState)
		if err != nil {
			t.Fatal(err)
		}
		anchor = filepath.Join(dir, key+".manifest")
	}
	check := func(want int) {
		t.Helper()
		files, err := filepath.Glob(filepath.Join(dir, "*.manifest"))
		if err != nil || len(files) != want {
			t.Fatalf("磁盘上快照清单数 = %d，希望为 %d，err=%v", len(files), want, err)
		}
		if want == 1 && files[0] != anchor {
			t.Fatalf("最后保留的清单 %s 与当前恢复锚点 %s 不符", files[0], anchor)
		}
	}
	check(snapshotRetirePerPass + 2)
	// 足够高的阈值确保下面几轮只清理既有快照。
	// 冷启动预热及后台工作尚未退出时，等待下一轮维护。
	for _, want := range []int{2, 1} {
		deadline := time.Now().Add(10 * time.Second)
		for {
			f.runtime.runSnapshotMaintenancePass(^uint64(0))
			files, err := filepath.Glob(filepath.Join(dir, "*.manifest"))
			if err != nil {
				t.Fatal(err)
			}
			if len(files) <= want || time.Now().After(deadline) {
				break
			}
			time.Sleep(25 * time.Millisecond)
		}
		check(want)
	}
}
