package storage

import (
	"bytes"
	"errors"
	"strings"
	"testing"

	"github.com/dong123444/RivetMQ/internal/dataquery"
	"github.com/dong123444/RivetMQ/internal/queue"
	"go.etcd.io/bbolt"
	"go.etcd.io/raft/v3/raftpb"
)

func TestDataQueryMessageIDExactMatchesPageByEntryPosition(t *testing.T) {
	s, b := stateFixture(t)
	identity := s.identity
	batch := queue.BatchCommand{
		Kind:         queue.CmdPublishBatch,
		QueueUID:     identity.Scope.QueueUID,
		PartitionUID: identity.Scope.PartitionUID,
		Publish: &queue.PublishBatchInput{
			Policy: queue.DefaultTaskPolicy(1),
			Envelopes: []queue.MessageEnvelope{
				{Metadata: queue.EnvelopeMetadata{MessageID: "精确MessageID"}, Body: []byte("first")},
				{Metadata: queue.EnvelopeMetadata{MessageID: "精确MessageID"}, Body: []byte("second")},
				{Metadata: queue.EnvelopeMetadata{MessageID: "精确MessageID-后缀"}, Body: []byte("prefix must not match")},
			},
		},
	}
	result, err := applyKernelBatchCommand(s, raftEntry(2), batch, b)
	if err != nil {
		t.Fatalf("真实 PublishBatch 失败: %v", err)
	}
	if len(result.Result.Items) != 3 || result.Result.Items[0].Code != queue.CodeApplied || result.Result.Items[1].Code != queue.CodeApplied || result.Result.Items[2].Code != queue.CodeApplied {
		t.Fatalf("PublishBatch 未建立预期消息事实: %+v", result.Result)
	}
	if result.Result.Items[0].EntryID.Position.Ordinal != 0 || result.Result.Items[1].EntryID.Position.Ordinal != 1 {
		t.Fatalf("夹具未产生真实非零 ordinal: %+v", result.Result.Items)
	}

	q := dataquery.Query{Kind: dataquery.KindMessageIDs, Consistency: dataquery.ConsistencyEventual, MessageID: "精确MessageID", Limit: 1}
	_, _, first, err := s.QueryData(q)
	if err != nil {
		t.Fatalf("合法的精确 MessageID 查询失败: %v", err)
	}
	if first.Outcome != dataquery.OutcomeOK || len(first.Messages) != 1 || first.Messages[0].Metadata.MessageID != q.MessageID {
		t.Fatalf("精确匹配第一页不正确: %+v", first)
	}
	if first.Messages[0].EntryID != result.Result.Items[0].EntryID || !first.Page.HasMore || len(first.Page.Cursor) == 0 {
		t.Fatalf("第一页位置/续页状态未绑定实际 EntryPosition: page=%+v items=%+v", first.Page, first.Messages)
	}

	q.Cursor = append([]byte(nil), first.Page.Cursor...)
	_, _, second, err := s.QueryData(q)
	if err != nil {
		t.Fatalf("合法的精确 MessageID 续页失败: %v", err)
	}
	if second.Outcome != dataquery.OutcomeOK || len(second.Messages) != 1 || second.Messages[0].EntryID != result.Result.Items[1].EntryID || second.Messages[0].Metadata.MessageID != q.MessageID {
		t.Fatalf("续页没有只返回下一条精确命中: %+v", second)
	}
}

func TestDataQueryAuditWatermarkReportsPrunedPrefix(t *testing.T) {
	s, b := stateFixture(t)
	published := stateApply(t, s, b, 2, statePublish())
	admin := queue.Command{
		Kind:         queue.CmdDiscard,
		QueueUID:     s.identity.Scope.QueueUID,
		PartitionUID: s.identity.Scope.PartitionUID,
		EntryID:      published.EntryID,
		Admin:        &queue.AdminInput{ExpectedState: queue.StateDLQ},
	}
	admin.Admin.Audit = queue.AuditContext{
		OwnerGroupUID: s.identity.Scope.OwnerGroupUID,
		ActionID:      "审计水位动作",
		Principal:     "测试主体",
		Operation:     admin.Kind,
		Reason:        "目标状态不符，保留拒绝审计",
		Policy:        queue.DefaultAuditPolicy(1),
		Target: queue.AdminTarget{
			QueueUID:      admin.QueueUID,
			PartitionUID:  admin.PartitionUID,
			EntryID:       admin.EntryID,
			ExpectedState: queue.StateDLQ,
		},
	}
	if result := stateApply(t, s, b, 3, admin); result.Code != queue.CodeInvalidState {
		t.Fatalf("管理命令未按预期留下真实拒绝结果: %+v", result)
	}
	prune := queue.Command{
		Kind:         queue.CmdPruneAuditRecords,
		QueueUID:     s.identity.Scope.QueueUID,
		PartitionUID: s.identity.Scope.PartitionUID,
		Prune:        &queue.PruneInput{Through: 1},
	}
	if result := stateApply(t, s, b, 4, prune); result.Code != queue.CodeApplied {
		t.Fatalf("Prune 未推进真实审计水位: %+v", result)
	}

	_, _, value, err := s.QueryData(dataquery.Query{
		Kind:          dataquery.KindAudit,
		Consistency:   dataquery.ConsistencyEventual,
		AfterSequence: 0,
		Limit:         1,
	})
	if err != nil {
		t.Fatalf("水位之前的合法审计查询失败: %v", err)
	}
	if value.Outcome != dataquery.OutcomeResultNotRetained || len(value.Audits) != 0 {
		t.Fatalf("清理前缀未返回 ResultNotRetained: %+v", value)
	}
	if value.Page.PrunedThrough != 1 || value.Page.PrunedAt != (queue.Position{Index: 4}) {
		t.Fatalf("审计水位与真实 Prune 事实不一致: %+v", value.Page)
	}
	_, _, unknown, err := s.QueryData(dataquery.Query{Kind: dataquery.KindAdminAction, Consistency: dataquery.ConsistencyEventual, ActionID: "从未出现的动作"})
	if err != nil || unknown.Outcome != dataquery.OutcomeNotFound || unknown.Action != nil {
		t.Fatalf("未知 Action 不得由其他动作或审计水位推断为曾经存在: value=%+v err=%v", unknown, err)
	}
}

func TestDataQueryMessageIndexRejectsWrongKeyAndOrphan(t *testing.T) {
	for _, mode := range []string{"wrong-key", "orphan"} {
		t.Run(mode, func(t *testing.T) {
			s, b := stateFixture(t)
			published := stateApply(t, s, b, 2, statePublish())
			var actualKey []byte
			if err := s.Read(func(read queue.ReadView) error {
				task, found := read.Task(published.EntryID)
				if !found {
					return errors.New("Publish 后任务缺失")
				}
				keys, err := taskIndexKeys(task)
				if err == nil {
					actualKey = bytes.Clone(keys[BucketMessage])
				}
				return err
			}); err != nil {
				t.Fatal(err)
			}
			if err := s.db.Update(func(tx *bbolt.Tx) error {
				bucket := tx.Bucket([]byte(BucketMessage))
				switch mode {
				case "wrong-key":
					if err := bucket.Delete(actualKey); err != nil {
						return err
					}
					prefix := actualKey[:2+len("相同消息ID")]
					otherKey, err := keyEntry(queue.EntryID{PartitionUID: s.identity.Scope.PartitionUID, Position: queue.Position{Index: 90, Ordinal: 7}})
					if err != nil {
						return err
					}
					key := append(bytes.Clone(prefix), otherKey...)
					return statePut(tx, BucketMessage, key, published.EntryID)
				case "orphan":
					missing := queue.EntryID{PartitionUID: s.identity.Scope.PartitionUID, Position: queue.Position{Index: 91, Ordinal: 2}}
					return statePut(tx, BucketMessage, actualKey, missing)
				default:
					return errors.New("未知索引损坏方式")
				}
			}); err != nil {
				t.Fatal(err)
			}
			_, _, _, err := s.QueryData(dataquery.Query{Kind: dataquery.KindMessageIDs, Consistency: dataquery.ConsistencyEventual, MessageID: "相同消息ID", Limit: 1})
			var fault *Fault
			if !errors.As(err, &fault) || fault.Code != FaultCorrupt {
				t.Fatalf("%s Message 索引必须报告真实关联损坏: %v", mode, err)
			}
		})
	}
}

func TestDataQueryCursorIsBoundToStorageIdentity(t *testing.T) {
	s, _ := stateFixture(t)
	q := dataquery.Query{Kind: dataquery.KindMessageIDs, Consistency: dataquery.ConsistencyEventual, MessageID: "cursor-binding", Limit: 1}
	foreign := dataquery.Binding{ClusterUID: "cluster-other", QueueUID: s.identity.Scope.QueueUID, PartitionUID: s.identity.Scope.PartitionUID, OwnerGroupUID: s.identity.Scope.OwnerGroupUID}
	cursor, err := dataquery.EncodeCursor(foreign, q, dataquery.CursorPosition{EntryPosition: queue.Position{Index: 7, Ordinal: 3}})
	if err != nil {
		t.Fatal(err)
	}
	q.Cursor = cursor
	_, _, _, err = s.QueryData(q)
	if !errors.Is(err, dataquery.ErrInvalidQuery) {
		t.Fatalf("跨 Cluster Binding 的 cursor 未按真实 storage identity 拒绝: %v", err)
	}
}

func TestDataQueryAggregateScanBudgetDoesNotPoisonStore(t *testing.T) {
	s, b := stateFixture(t)
	envelopes := make([]queue.MessageEnvelope, 20)
	for index := range envelopes {
		envelopes[index] = queue.MessageEnvelope{Metadata: queue.EnvelopeMetadata{MessageID: "aggregate-budget"}, Body: []byte("x")}
	}
	command := queue.BatchCommand{Kind: queue.CmdPublishBatch, QueueUID: s.identity.Scope.QueueUID, PartitionUID: s.identity.Scope.PartitionUID, Publish: &queue.PublishBatchInput{Envelopes: envelopes, Policy: queue.DefaultTaskPolicy(1)}}
	result, err := applyKernelBatchCommand(s, raftEntry(2), command, b)
	if err != nil || len(result.Result.Items) != len(envelopes) {
		t.Fatalf("批量发布预算事实失败: items=%d err=%v", len(result.Result.Items), err)
	}
	if err := s.db.Update(func(tx *bbolt.Tx) error {
		for _, item := range result.Result.Items {
			key, err := keyEntry(item.EntryID)
			if err != nil {
				return err
			}
			view := newTxView(tx, s.identity)
			task, found := view.Task(item.EntryID)
			if !found || view.Err() != nil {
				return errors.Join(view.Err(), errors.New("批量任务预算夹具缺失"))
			}
			task.Metadata.RoutingKey = strings.Repeat("r", 120<<10)
			if err := statePut(tx, BucketTasks, key, task); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	_, _, _, err = s.QueryData(dataquery.Query{Kind: dataquery.KindMessageIDs, Consistency: dataquery.ConsistencyEventual, MessageID: "aggregate-budget", Limit: 32})
	var budgetErr dataquery.BudgetError
	if !errors.As(err, &budgetErr) || budgetErr.LimitBytes != dataQueryMaxScanBytes || budgetErr.RequiredBytes <= budgetErr.LimitBytes {
		t.Fatalf("合法的累计扫描超额行必须返回2MiB预算错误: %v", err)
	}
	if meta, err := s.Meta(); err != nil || meta.AppliedIndex != 2 {
		t.Fatalf("累计预算拒绝改变 applied 或 storage 健康: meta=%+v err=%v", meta, err)
	}
	count := 0
	if err := s.VisitTasks(func(queue.TaskRecord, BodyRef) error { count++; return nil }); err != nil || count != len(envelopes) {
		t.Fatalf("累计预算拒绝污染任务状态: count=%d err=%v", count, err)
	}
}

func raftEntry(index uint64) raftpb.Entry {
	return raftpb.Entry{Index: index, Term: 1}
}
