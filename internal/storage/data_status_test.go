package storage

import (
	"errors"
	"fmt"
	"testing"

	"github.com/dong123444/RivetMQ/internal/dataquery"
	"github.com/dong123444/RivetMQ/internal/queue"
	"go.etcd.io/bbolt"
)

func BenchmarkPartitionStatus(b *testing.B) {
	store, body := stateFixture(b)
	const batchSize, batches = 25, 40
	for batch := 0; batch < batches; batch++ {
		envelopes := make([]queue.MessageEnvelope, batchSize)
		for i := range envelopes {
			envelopes[i] = queue.MessageEnvelope{Metadata: queue.EnvelopeMetadata{MessageID: fmt.Sprintf("status-%d-%d", batch, i)}, Body: []byte("fixture")}
		}
		result, err := applyKernelBatchCommand(store, raftEntry(uint64(batch+2)), queue.BatchCommand{
			Kind: queue.CmdPublishBatch, QueueUID: store.identity.Scope.QueueUID, PartitionUID: store.identity.Scope.PartitionUID,
			Publish: &queue.PublishBatchInput{Policy: queue.DefaultTaskPolicy(1), Envelopes: envelopes},
		}, body)
		if err != nil || len(result.Result.Items) != batchSize {
			b.Fatalf("无法准备状态计数基准数据: %v", err)
		}
	}
	q := dataquery.Query{Kind: dataquery.KindPartitionStatus, Consistency: dataquery.ConsistencyEventual}
	for _, test := range []struct {
		name string
		read func() (StateMeta, queue.QueueState, dataquery.Value, error)
	}{
		{"scan", func() (StateMeta, queue.QueueState, dataquery.Value, error) { return store.QueryData(q) }},
		{"committed", store.ReadCommittedPartitionStatus},
	} {
		b.Run(test.name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				_, _, result, err := test.read()
				if err != nil || result.Outcome != dataquery.OutcomeOK || result.PartitionCounts.Available != batches*batchSize {
					b.Fatalf("计数错误: %+v %v", result, err)
				}
			}
		})
	}
}

func TestDataQueryPartitionStatusReturnsAppliedStateCounts(t *testing.T) {
	store, body := stateFixture(t)
	published := stateApply(t, store, body, 2, statePublish())
	if published.Code != queue.CodeApplied {
		t.Fatalf("Publish 未创建有效事实: %+v", published)
	}
	meta, _, value, err := store.QueryData(dataquery.Query{Kind: dataquery.KindPartitionStatus, Consistency: dataquery.ConsistencyLinearizable})
	if err != nil {
		t.Fatalf("读取真实分区状态计数失败: %v", err)
	}
	if value.Outcome != dataquery.OutcomeOK || value.PartitionCounts.Available != 1 || meta.AppliedIndex != 2 {
		t.Fatalf("分区计数未对应同事务 applied 状态: meta=%+v value=%+v", meta, value)
	}
	if !value.ReadyHeadKnown || value.ReadyHead != (queue.Position{Index: 2}) {
		t.Fatalf("队首应来自同一事务的 ready 索引: %+v", value.ReadyHead)
	}
}

func TestDataQueryPartitionStatusBudgetNeverReturnsPartialCounts(t *testing.T) {
	store, body := stateFixture(t)
	result, err := applyKernelBatchCommand(store, raftEntry(2), queue.BatchCommand{
		Kind: queue.CmdPublishBatch, QueueUID: store.identity.Scope.QueueUID, PartitionUID: store.identity.Scope.PartitionUID,
		Publish: &queue.PublishBatchInput{Policy: queue.DefaultTaskPolicy(1), Envelopes: []queue.MessageEnvelope{
			{Metadata: queue.EnvelopeMetadata{MessageID: "status-budget-a"}, Body: []byte("a")},
			{Metadata: queue.EnvelopeMetadata{MessageID: "status-budget-b"}, Body: []byte("b")},
		}},
	}, body)
	if err != nil || len(result.Result.Items) != 2 || result.Result.Items[0].Code != queue.CodeApplied || result.Result.Items[1].Code != queue.CodeApplied {
		t.Fatalf("准备分区状态预算事实失败: result=%+v err=%v", result, err)
	}
	for _, limits := range []struct {
		name  string
		tasks int
		bytes uint64
	}{{name: "task_count", tasks: 1, bytes: dataQueryStatusMaxBytes}, {name: "byte_budget", tasks: dataQueryStatusMaxTasks, bytes: 1}} {
		t.Run(limits.name, func(t *testing.T) {
			err := store.db.View(func(tx *bbolt.Tx) error {
				view := newTxView(tx, store.identity)
				meta, err := stateMeta(tx)
				if err != nil {
					return err
				}
				value, err := dataQueryPartitionStatusWithLimits(tx, view, newDataQueryBudget(tx), meta, limits.tasks, limits.bytes)
				if err != nil {
					return err
				}
				if value.Outcome != dataquery.OutcomeBudgetExceeded || value.PartitionCounts != (dataquery.PartitionCounts{}) {
					return errors.New("超预算查询必须丢弃所有部分计数")
				}
				if !value.ReadyHeadKnown || value.ReadyHead != (queue.Position{Index: 2}) {
					return errors.New("任务计数超预算时应保留独立读取的队首位置")
				}
				return nil
			})
			if err != nil {
				t.Fatalf("有界 PartitionStatus 查询失败: %v", err)
			}
		})
	}
}
