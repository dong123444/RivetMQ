package node

import (
	"path/filepath"
	"testing"
	"time"

	"github.com/dong123444/RivetMQ/internal/logcodec"
	"github.com/dong123444/RivetMQ/internal/partition"
	"github.com/dong123444/RivetMQ/internal/storage"
)

// TestSnapshotMaintenanceIdleGate验证"apply位点两轮不变"门控：首次观察不算空闲，
// 连续两轮相同才放行，位点变化则重置。
func TestSnapshotMaintenanceIdleGate(t *testing.T) {
	r := &Runtime{snapshotLastTick: make(map[logcodec.Scope]snapshotTickState)}
	scope := logcodec.Scope{QueueUID: "q", PartitionUID: "p"}
	if r.snapshotTickIdle(scope, 100) {
		t.Fatal("首次观察不应判定空闲")
	}
	if !r.snapshotTickIdle(scope, 100) {
		t.Fatal("连续两轮相同应判定空闲")
	}
	if r.snapshotTickIdle(scope, 101) {
		t.Fatal("位点变化后不应立即判定空闲")
	}
	if !r.snapshotTickIdle(scope, 101) {
		t.Fatal("新位点两轮相同应判定空闲")
	}
	r.resetSnapshotTick(scope)
	if r.snapshotTickIdle(scope, 101) {
		t.Fatal("重置后应重新观察")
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
	// 节点后台的授权提交可能更新 Applied，维护需要再次观察到空闲。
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
