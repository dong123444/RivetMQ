package storage

import (
	"errors"
	"testing"

	"github.com/dong123444/RivetMQ/internal/dataquery"
	"github.com/dong123444/RivetMQ/internal/queue"
	"go.etcd.io/bbolt"
)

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
				return nil
			})
			if err != nil {
				t.Fatalf("有界 PartitionStatus 查询失败: %v", err)
			}
		})
	}
}
