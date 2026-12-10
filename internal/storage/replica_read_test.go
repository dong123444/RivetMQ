package storage

import (
	"reflect"
	"testing"
)

func TestReplicaFactsStateStoreExposesAtomicReplicaState(t *testing.T) {
	method, ok := reflect.TypeOf((*StateStore)(nil)).MethodByName("ReplicaState")
	if !ok {
		t.Fatal("StateStore缺少ReplicaState，尚不能原子读取同一视图中的StateMeta与QueueState")
	}
	if method.Type.NumIn() != 1 || method.Type.NumOut() != 2 {
		t.Fatalf("ReplicaState签名不符: %v", method.Type)
	}
	result := method.Type.Out(0)
	meta, hasMeta := result.FieldByName("Meta")
	queue, hasQueue := result.FieldByName("Queue")
	if !hasMeta || meta.Type != reflect.TypeOf(StateMeta{}) || !hasQueue || queue.Type.PkgPath() != "github.com/dong123444/RivetMQ/internal/queue" {
		t.Fatalf("ReplicaState必须同时包含StateMeta和queue.QueueState，实际=%v", result)
	}
}
