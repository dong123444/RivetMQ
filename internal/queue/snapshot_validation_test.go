package queue

import (
	"reflect"
	"testing"
)

func TestSnapshotTaskValidationAllModes(t *testing.T) {
	for _, mode := range []QueueMode{ModeActive, ModePausedAll, ModeCreating, ModeDeleted} {
		for _, owner := range []OwnerGroupState{OwnerActive, OwnerArchived} {
			t.Run(string(mode)+"/"+string(owner), func(t *testing.T) {
				f := reduceFixtureNew(t, 3)
				token := TokenHash{1}
				f.claim(t, token)
				f.run(t, f.renew(token, 1), CodeApplied)
				f.view.queue.Fence.Mode, f.view.queue.OwnerState = mode, owner
				task, _ := f.view.Task(f.id)
				before := f.view.clone()
				if err := ValidateSnapshotTask(f.view, task); err != nil {
					t.Fatal(err)
				}
				if !reflect.DeepEqual(before, f.view) {
					t.Fatal("校验修改逻辑视图")
				}
				delete(f.view.renew, f.id)
				if err := ValidateSnapshotTask(f.view, task); err == nil {
					t.Fatal("业务门禁吞掉缺失续租证明")
				}
			})
		}
	}
}

func TestSnapshotTaskValidationArguments(t *testing.T) {
	f := reduceFixtureNew(t, 3)
	task, _ := f.view.Task(f.id)
	if ValidateSnapshotTask(nil, task) == nil {
		t.Fatal("nil视图")
	}
	bad := task.Clone()
	bad.QueueUID = "foreign"
	if ValidateSnapshotTask(f.view, bad) == nil {
		t.Fatal("跨队列任务")
	}
	bad = task.Clone()
	bad.State = "invalid"
	if ValidateSnapshotTask(f.view, bad) == nil {
		t.Fatal("非法任务")
	}
}
