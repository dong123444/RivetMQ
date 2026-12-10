package partition

import (
	"github.com/dong123444/RivetMQ/internal/queue"
	"testing"
)

func TestTelemetryFullQueueDrops(t *testing.T) {
	events := make(chan Event, 1)
	if !enqueueEvent(events, Event{Kind: "APPLY", Position: queue.Position{Index: 1}}) {
		t.Fatal("空队列丢弃")
	}
	if enqueueEvent(events, Event{Position: queue.Position{Index: 2}}) {
		t.Fatal("满队列仍写入")
	}
	if (<-events).Position.Index != 1 {
		t.Fatal("替换首事件")
	}
}
