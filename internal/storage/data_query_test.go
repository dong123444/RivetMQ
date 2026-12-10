package storage

import (
	"crypto/sha256"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/dong123444/RivetMQ/internal/dataquery"
	"github.com/dong123444/RivetMQ/internal/queue"
	"go.etcd.io/bbolt"
	"go.etcd.io/raft/v3/raftpb"
)

func TestDataQueryReturnsMetaQueueAndTaskFromAppliedState(t *testing.T) {
	s, b := stateFixture(t)
	published := stateApply(t, s, b, 2, statePublish())
	if published.Code != queue.CodeApplied {
		t.Fatalf("Publish 未创建有效事实: %+v", published)
	}
	fence := queue.Command{
		Kind:         queue.CmdQueueFence,
		QueueUID:     s.identity.Scope.QueueUID,
		PartitionUID: s.identity.Scope.PartitionUID,
		Fence:        &queue.QueueFenceInput{Epoch: 2, Mode: queue.ModePausedPublish},
	}
	if result := stateApply(t, s, b, 3, fence); result.Code != queue.CodeApplied {
		t.Fatalf("QueueFence 未创建有效事实: %+v", result)
	}

	meta, gotQueue, value, err := s.QueryData(dataquery.Query{
		Kind:        dataquery.KindTask,
		Consistency: dataquery.ConsistencyEventual,
		EntryID:     published.EntryID,
	})
	if err != nil {
		t.Fatalf("合法的已初始化 Task 查询失败: %v", err)
	}
	if meta.AppliedIndex != 3 || meta.AppliedTerm != 1 {
		t.Fatalf("查询返回的应用元数据不对应已提交事实: %+v", meta)
	}
	if err := gotQueue.Validate(); err != nil {
		t.Fatalf("查询返回无效 Queue 状态: %+v: %v", gotQueue, err)
	}
	if gotQueue.QueueUID != s.identity.Scope.QueueUID || gotQueue.PartitionUID != s.identity.Scope.PartitionUID || gotQueue.OwnerGroupUID != s.identity.Scope.OwnerGroupUID {
		t.Fatalf("查询 Queue 身份与存储身份不一致: %+v", gotQueue)
	}
	if gotQueue.Fence.Epoch != 2 || gotQueue.Fence.Position != (queue.Position{Index: 3}) || gotQueue.Fence.Mode != queue.ModePausedPublish {
		t.Fatalf("QueueFence 与同一 applied 状态不一致: %+v", gotQueue.Fence)
	}
	if value.Outcome != dataquery.OutcomeOK || value.Task == nil {
		t.Fatalf("有效 Task 未投影为 OK: %+v", value)
	}
	if value.Task.EntryID != published.EntryID || value.Task.Generation != 0 || value.Task.State != queue.StateAvailable || value.Task.Metadata.MessageID != "相同消息ID" {
		t.Fatalf("Task 摘要与真实 Publish 结果不一致: %+v", value.Task)
	}
	if value.Task.EntryID.Position.Ordinal != published.EntryID.Position.Ordinal {
		t.Fatalf("Task 位置 ordinal 与真实结果不一致: %+v / %+v", value.Task.EntryID, published.EntryID)
	}
}

func TestDataQueryDeliveryRequiresMatchingTokenCapability(t *testing.T) {
	s, b := stateFixture(t)
	published := stateApply(t, s, b, 2, statePublish())
	rawToken := make([]byte, 32)
	for i := range rawToken {
		rawToken[i] = byte(i + 1)
	}
	tokenHash := queue.TokenHash(sha256.Sum256(rawToken))
	claim := queue.Command{
		Kind:         queue.CmdClaim,
		QueueUID:     s.identity.Scope.QueueUID,
		PartitionUID: s.identity.Scope.PartitionUID,
		EntryID:      published.EntryID,
		Claim: &queue.ClaimInput{
			ExpectedReadySequence: published.EntryID.Position,
			TokenHash:             tokenHash,
			LeaseDuration:         statePublish().Publish.Policy.LeaseDuration,
		},
	}
	if result := stateApply(t, s, b, 3, claim); result.Code != queue.CodeApplied {
		t.Fatalf("Claim 未创建有效活动 token 事实: %+v", result)
	}

	request, err := dataquery.NewDeliveryRequest(published.EntryID, 0, rawToken)
	if err != nil {
		t.Fatalf("合法的32字节 token 请求被拒绝: %v", err)
	}
	_, _, matched, err := s.QueryData(request.Query())
	if err != nil {
		t.Fatalf("合法的 generation=0 能力查询失败: %v", err)
	}
	if matched.Outcome != dataquery.OutcomeOK || matched.Delivery == nil || matched.Delivery.State != dataquery.DeliveryActive || matched.Delivery.DeliveryCount != 1 {
		t.Fatalf("匹配的消费能力未得到活动投影: %+v", matched)
	}

	wrongToken := append([]byte(nil), rawToken...)
	wrongToken[0] ^= 0xff
	wrongRequest, err := dataquery.NewDeliveryRequest(published.EntryID, 0, wrongToken)
	if err != nil {
		t.Fatal(err)
	}
	_, _, wrong, err := s.QueryData(wrongRequest.Query())
	if err != nil {
		t.Fatalf("错误 token 的合法查询失败: %v", err)
	}
	missingID := queue.EntryID{PartitionUID: published.EntryID.PartitionUID, Position: queue.Position{Index: 99}}
	missingRequest, err := dataquery.NewDeliveryRequest(missingID, 0, wrongToken)
	if err != nil {
		t.Fatal(err)
	}
	_, _, missing, err := s.QueryData(missingRequest.Query())
	if err != nil {
		t.Fatalf("不存在任务的合法查询失败: %v", err)
	}
	if wrong.Delivery == nil || missing.Delivery == nil || *wrong.Delivery != *missing.Delivery {
		t.Fatalf("错误 token 与缺失任务投影不同: wrong=%+v missing=%+v", wrong, missing)
	}
	if wrong.Delivery.State != dataquery.DeliveryInactiveOrResultNotRetained || wrong.Delivery.DeliveryCount != 0 {
		t.Fatalf("错误 token 暴露了活动任务详情: %+v", wrong.Delivery)
	}
}

func TestDataQueryTerminalWatermarkReportsPrunedPrefix(t *testing.T) {
	s, b := stateFixture(t)
	published := stateApply(t, s, b, 2, statePublish())
	tokenHash := queue.TokenHash{3}
	claim := queue.Command{
		Kind:         queue.CmdClaim,
		QueueUID:     s.identity.Scope.QueueUID,
		PartitionUID: s.identity.Scope.PartitionUID,
		EntryID:      published.EntryID,
		Claim: &queue.ClaimInput{
			ExpectedReadySequence: published.EntryID.Position,
			TokenHash:             tokenHash,
			LeaseDuration:         statePublish().Publish.Policy.LeaseDuration,
		},
	}
	if result := stateApply(t, s, b, 3, claim); result.Code != queue.CodeApplied {
		t.Fatalf("Claim 未创建有效事实: %+v", result)
	}
	ack := queue.Command{
		Kind:         queue.CmdACK,
		QueueUID:     s.identity.Scope.QueueUID,
		PartitionUID: s.identity.Scope.PartitionUID,
		EntryID:      published.EntryID,
		ACK:          &queue.ACKInput{TokenHash: tokenHash},
	}
	if result := stateApply(t, s, b, 4, ack); result.Code != queue.CodeApplied {
		t.Fatalf("ACK 未创建终态事实: %+v", result)
	}
	prune := queue.Command{
		Kind:         queue.CmdPruneTerminalReceipts,
		QueueUID:     s.identity.Scope.QueueUID,
		PartitionUID: s.identity.Scope.PartitionUID,
		Prune:        &queue.PruneInput{Through: 1},
	}
	if result := stateApply(t, s, b, 5, prune); result.Code != queue.CodeApplied {
		t.Fatalf("Prune 未推进真实终态水位: %+v", result)
	}

	_, _, value, err := s.QueryData(dataquery.Query{
		Kind:          dataquery.KindTerminal,
		Consistency:   dataquery.ConsistencyEventual,
		AfterSequence: 0,
		Limit:         1,
	})
	if err != nil {
		t.Fatalf("水位之前的合法终态查询失败: %v", err)
	}
	if value.Outcome != dataquery.OutcomeResultNotRetained || len(value.Terminals) != 0 {
		t.Fatalf("清理前缀未返回 ResultNotRetained: %+v", value)
	}
	if value.Page.PrunedThrough != 1 || value.Page.PrunedAt != (queue.Position{Index: 5}) {
		t.Fatalf("终态水位与真实 Prune 事实不一致: %+v", value.Page)
	}
}

func TestDataQueryUsesCurrentAppliedIndexAfterNoop(t *testing.T) {
	s, b := stateFixture(t)
	published := stateApply(t, s, b, 2, statePublish())
	if err := s.ApplyNoop(raftpb.Entry{Index: 3, Term: 1}); err != nil {
		t.Fatal(err)
	}
	meta, _, value, err := s.QueryData(dataquery.Query{Kind: dataquery.KindTask, Consistency: dataquery.ConsistencyEventual, EntryID: published.EntryID})
	if err != nil {
		t.Fatalf("合法查询失败: %v", err)
	}
	if meta.AppliedIndex != 3 || value.Task == nil || value.Task.EntryID != published.EntryID {
		t.Fatalf("applied 与同一已应用视图中的 Task 不一致: meta=%+v value=%+v", meta, value)
	}
}

func TestDataQueryMissingTaskIsNotFoundAndFutureTaskIsCorrupt(t *testing.T) {
	s, b := stateFixture(t)
	missingID := queue.EntryID{PartitionUID: s.identity.Scope.PartitionUID, Position: queue.Position{Index: 9, Ordinal: 2}}
	_, _, missing, err := s.QueryData(dataquery.Query{Kind: dataquery.KindTask, Consistency: dataquery.ConsistencyEventual, EntryID: missingID})
	if err != nil || missing.Outcome != dataquery.OutcomeNotFound {
		t.Fatalf("合法缺失 Task 必須明確返回 NOT_FOUND: value=%+v err=%v", missing, err)
	}

	published := stateApply(t, s, b, 2, statePublish())
	if err := s.db.Update(func(tx *bbolt.Tx) error {
		oldKey, err := keyEntry(published.EntryID)
		if err != nil {
			return err
		}
		view := newTxView(tx, s.identity)
		task, found := view.Task(published.EntryID)
		if !found || view.Err() != nil {
			return errors.Join(view.Err(), errors.New("未来位置夹具缺少任务"))
		}
		ref, err := stateBodyRef(tx, task)
		if err != nil {
			return err
		}
		if err := removeTaskIndexes(tx, task); err != nil {
			return err
		}
		if err := tx.Bucket([]byte(BucketTasks)).Delete(oldKey); err != nil {
			return err
		}
		if err := tx.Bucket([]byte(BucketBodyRefs)).Delete(oldKey); err != nil {
			return err
		}
		task.ID.Position = queue.Position{Index: 99, Ordinal: 3}
		task.ReadySequence = task.ID.Position
		ref.EntryID = task.ID
		newKey, err := keyEntry(task.ID)
		if err != nil {
			return err
		}
		if err := statePut(tx, BucketTasks, newKey, task); err != nil {
			return err
		}
		if err := statePut(tx, BucketBodyRefs, newKey, ref); err != nil {
			return err
		}
		indexes, err := taskIndexKeys(task)
		if err != nil {
			return err
		}
		for name, key := range indexes {
			if err := statePut(tx, name, key, task.ID); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	futureID := queue.EntryID{PartitionUID: published.EntryID.PartitionUID, Position: queue.Position{Index: 99, Ordinal: 3}}
	_, _, _, err = s.QueryData(dataquery.Query{Kind: dataquery.KindTask, Consistency: dataquery.ConsistencyEventual, EntryID: futureID})
	var fault *Fault
	if !errors.As(err, &fault) || fault.Code != FaultCorrupt {
		t.Fatalf("匹配 physical key 的未来 Task 必须是损坏，不得伪装 NOT_FOUND: %v", err)
	}
}

func TestDataQueryOversizedHistoricalTaskIsBudgetNotCorruption(t *testing.T) {
	s, b := stateFixture(t)
	published := stateApply(t, s, b, 2, statePublish())
	if err := s.db.Update(func(tx *bbolt.Tx) error {
		key, err := keyEntry(published.EntryID)
		if err != nil {
			return err
		}
		view := newTxView(tx, s.identity)
		task, found := view.Task(published.EntryID)
		if !found || view.Err() != nil {
			return errors.Join(view.Err(), errors.New("大历史行夹具缺少任务"))
		}
		task.Metadata.RoutingKey = strings.Repeat("r", int(dataQueryMaxRowBytes))
		return statePut(tx, BucketTasks, key, task)
	}); err != nil {
		t.Fatal(err)
	}
	query := dataquery.Query{Kind: dataquery.KindTask, Consistency: dataquery.ConsistencyEventual, EntryID: published.EntryID}
	_, _, _, err := s.QueryData(query)
	if !errors.Is(err, dataquery.ErrBudgetExceeded) {
		t.Fatalf("合法但超查询行预算的历史 Task 必须返回预算拒绝: %v", err)
	}
	var fault *Fault
	if errors.As(err, &fault) && fault.Code == FaultCorrupt {
		t.Fatalf("历史行超预算错误分类成损坏: %v", err)
	}

	rawToken := make([]byte, 32)
	request, err := dataquery.NewDeliveryRequest(published.EntryID, 0, rawToken)
	if err != nil {
		t.Fatal(err)
	}
	_, _, _, err = s.QueryData(request.Query())
	if !errors.Is(err, dataquery.ErrQueryUnavailable) || errors.Is(err, dataquery.ErrBudgetExceeded) {
		t.Fatalf("Delivery 行预算异常必须统一为不可用: %v", err)
	}
	var budgetFault *Fault
	if errors.As(err, &budgetFault) {
		t.Fatalf("Delivery 行预算拒绝不应包装成 storage fault: %v", err)
	}
	if meta, err := s.Meta(); err != nil || meta.AppliedIndex != 2 {
		t.Fatalf("预算拒绝改变 storage 健康或 applied 状态: meta=%+v err=%v", meta, err)
	}
	if err := s.Read(func(view queue.ReadView) error {
		if _, found := view.Task(published.EntryID); !found {
			return errors.New("预算拒绝后任务不再可读")
		}
		return nil
	}); err != nil {
		t.Fatalf("预算拒绝污染 storage 读取状态: %v", err)
	}
}

func TestDataQueryDeliveryIOMustBeUnavailable(t *testing.T) {
	s, b := stateFixture(t)
	published := stateApply(t, s, b, 2, statePublish())
	request, err := dataquery.NewDeliveryRequest(published.EntryID, 0, make([]byte, 32))
	if err != nil {
		t.Fatal(err)
	}
	dbPath := s.db.Path()
	if err := s.db.Close(); err != nil {
		t.Fatal(err)
	}
	_, _, _, err = s.QueryData(request.Query())
	if !errors.Is(err, dataquery.ErrQueryUnavailable) {
		t.Fatalf("Delivery 底层 I/O 失败必须统一为查询不可用: %v", err)
	}
	var fault *Fault
	if !errors.As(err, &fault) || fault.Code != FaultIO {
		t.Fatalf("Delivery 底层 I/O 失败必须保留 FaultIO 类型: %v", err)
	}
	if strings.Contains(err.Error(), dbPath) || strings.Contains(err.Error(), bbolt.ErrDatabaseNotOpen.Error()) {
		t.Fatalf("Delivery 查询错误文本泄露路径或底层原因: %v", err)
	}
}

func TestDataQueryReturnsMatchingRenewACKAndNACKReceipts(t *testing.T) {
	s, b := stateFixture(t)
	policy := statePublish().Publish.Policy
	firstRaw := []byte("0123456789abcdefghijklmnopqrstuv")
	firstHash := queue.TokenHash(sha256.Sum256(firstRaw))
	first := stateApply(t, s, b, 2, statePublish())
	claim := queue.Command{Kind: queue.CmdClaim, QueueUID: s.identity.Scope.QueueUID, PartitionUID: s.identity.Scope.PartitionUID, EntryID: first.EntryID, Claim: &queue.ClaimInput{ExpectedReadySequence: first.EntryID.Position, TokenHash: firstHash, LeaseDuration: policy.LeaseDuration}}
	if result := stateApply(t, s, b, 3, claim); result.Code != queue.CodeApplied {
		t.Fatalf("首个 Claim 失败: %+v", result)
	}
	renew := queue.Command{Kind: queue.CmdRenew, QueueUID: s.identity.Scope.QueueUID, PartitionUID: s.identity.Scope.PartitionUID, EntryID: first.EntryID, Renew: &queue.RenewInput{TokenHash: firstHash, ExpectedRevision: 1, LeaseDuration: policy.LeaseDuration}}
	if result := stateApply(t, s, b, 4, renew); result.Code != queue.CodeApplied {
		t.Fatalf("Renew 失败: %+v", result)
	}
	ack := queue.Command{Kind: queue.CmdACK, QueueUID: s.identity.Scope.QueueUID, PartitionUID: s.identity.Scope.PartitionUID, EntryID: first.EntryID, ACK: &queue.ACKInput{TokenHash: firstHash}}
	if result := stateApply(t, s, b, 5, ack); result.Code != queue.CodeApplied {
		t.Fatalf("ACK 失败: %+v", result)
	}
	firstRequest, err := dataquery.NewDeliveryRequest(first.EntryID, 0, firstRaw)
	if err != nil {
		t.Fatal(err)
	}
	_, _, completed, err := s.QueryData(firstRequest.Query())
	if err != nil {
		t.Fatalf("完成任务的匹配查询失败: %v", err)
	}
	if completed.Delivery == nil || completed.Delivery.State != dataquery.DeliveryInactiveOrResultNotRetained || completed.Delivery.Receipts.Renew == nil || completed.Delivery.Receipts.Renew.ToRevision != 2 || completed.Delivery.Receipts.Completion == nil || completed.Delivery.Receipts.Completion.Code != queue.CodeApplied {
		t.Fatalf("真实 Renew/ACK 首结果没有按 token 匹配投影: %+v", completed)
	}

	secondRaw := []byte("abcdefghijklmnopqrstuvwxyz012345")
	secondHash := queue.TokenHash(sha256.Sum256(secondRaw))
	second := stateApply(t, s, b, 6, statePublish())
	claim = queue.Command{Kind: queue.CmdClaim, QueueUID: s.identity.Scope.QueueUID, PartitionUID: s.identity.Scope.PartitionUID, EntryID: second.EntryID, Claim: &queue.ClaimInput{ExpectedReadySequence: second.EntryID.Position, TokenHash: secondHash, LeaseDuration: policy.LeaseDuration}}
	if result := stateApply(t, s, b, 7, claim); result.Code != queue.CodeApplied {
		t.Fatalf("第二个 Claim 失败: %+v", result)
	}
	nack := queue.Command{Kind: queue.CmdRetryableNACK, QueueUID: s.identity.Scope.QueueUID, PartitionUID: s.identity.Scope.PartitionUID, EntryID: second.EntryID, NACK: &queue.NACKInput{TokenHash: secondHash, ExpectedRevision: 1, RetryDelay: time.Second, NextRetryGeneration: 1}}
	nackResult := stateApply(t, s, b, 8, nack)
	if nackResult.Code != queue.CodeApplied {
		t.Fatalf("Retryable NACK 失败: %+v", nackResult)
	}
	secondRequest, err := dataquery.NewDeliveryRequest(second.EntryID, 0, secondRaw)
	if err != nil {
		t.Fatal(err)
	}
	_, _, retrying, err := s.QueryData(secondRequest.Query())
	if err != nil {
		t.Fatalf("NACK 任务的匹配查询失败: %v", err)
	}
	if retrying.Delivery == nil || retrying.Delivery.State != dataquery.DeliveryInactiveOrResultNotRetained || retrying.Delivery.DeliveryCount != 0 || retrying.Delivery.Receipts.Disposition == nil || retrying.Delivery.Receipts.Disposition.Kind != queue.CmdRetryableNACK || retrying.Delivery.Receipts.Disposition.FromRevision != 1 || retrying.Delivery.Receipts.Disposition.FirstResult != nackResult {
		t.Fatalf("真实 NACK 首结果没有按 token 匹配投影: %+v", retrying)
	}
}

func TestDataQueryExpireLateACKCompletionAndNewClaimTokenFencing(t *testing.T) {
	t.Run("expire_then_late_ack", func(t *testing.T) {
		s, b := stateFixture(t)
		policy := statePublish().Publish.Policy
		rawToken := []byte("0123456789abcdefghijklmnopqrstuv")
		tokenHash := queue.TokenHash(sha256.Sum256(rawToken))
		published := stateApply(t, s, b, 2, statePublish())
		claim := queue.Command{Kind: queue.CmdClaim, QueueUID: s.identity.Scope.QueueUID, PartitionUID: s.identity.Scope.PartitionUID, EntryID: published.EntryID, Claim: &queue.ClaimInput{ExpectedReadySequence: published.EntryID.Position, TokenHash: tokenHash, LeaseDuration: policy.LeaseDuration}}
		if result := stateApply(t, s, b, 3, claim); result.Code != queue.CodeApplied {
			t.Fatalf("初始 Claim 失败: %+v", result)
		}
		expire := queue.Command{Kind: queue.CmdExpire, QueueUID: s.identity.Scope.QueueUID, PartitionUID: s.identity.Scope.PartitionUID, EntryID: published.EntryID, Expire: &queue.ExpireInput{TokenHash: tokenHash, ExpectedRevision: 1, RetryDelay: time.Second, NextRetryGeneration: 1}}
		if result := stateApply(t, s, b, 4, expire); result.Code != queue.CodeApplied {
			t.Fatalf("真实 Expire 失败: %+v", result)
		}
		request, err := dataquery.NewDeliveryRequest(published.EntryID, 0, rawToken)
		if err != nil {
			t.Fatal(err)
		}
		_, _, late, err := s.QueryData(request.Query())
		if err != nil || late.Delivery == nil || late.Delivery.State != dataquery.DeliveryLateACKAllowed || late.Delivery.LeaseRevision != 0 || late.Delivery.LeaseDuration != 0 {
			t.Fatalf("Expire 应保留 late ACK 资格且不暴露当前租约：value=%+v err=%v", late.Delivery, err)
		}
		ack := queue.Command{Kind: queue.CmdACK, QueueUID: s.identity.Scope.QueueUID, PartitionUID: s.identity.Scope.PartitionUID, EntryID: published.EntryID, ACK: &queue.ACKInput{TokenHash: tokenHash}}
		ackResult := stateApply(t, s, b, 5, ack)
		if ackResult.Code != queue.CodeApplied {
			t.Fatalf("late ACK 未完成任务: %+v", ackResult)
		}
		_, _, completed, err := s.QueryData(request.Query())
		if err != nil || completed.Delivery == nil || completed.Delivery.State != dataquery.DeliveryInactiveOrResultNotRetained || completed.Delivery.Receipts.Completion == nil || *completed.Delivery.Receipts.Completion != ackResult {
			t.Fatalf("late ACK 完成后未保留匹配的完整首次回执：value=%+v err=%v", completed.Delivery, err)
		}
	})

	t.Run("new_claim_invalidates_old_token", func(t *testing.T) {
		s, b := stateFixture(t)
		policy := statePublish().Publish.Policy
		oldRaw := []byte("old-token-0123456789abcdefghijkl")
		newRaw := []byte("new-token-0123456789abcdefghijkl")
		oldHash := queue.TokenHash(sha256.Sum256(oldRaw))
		newHash := queue.TokenHash(sha256.Sum256(newRaw))
		published := stateApply(t, s, b, 2, statePublish())
		claim := queue.Command{Kind: queue.CmdClaim, QueueUID: s.identity.Scope.QueueUID, PartitionUID: s.identity.Scope.PartitionUID, EntryID: published.EntryID, Claim: &queue.ClaimInput{ExpectedReadySequence: published.EntryID.Position, TokenHash: oldHash, LeaseDuration: policy.LeaseDuration}}
		if result := stateApply(t, s, b, 3, claim); result.Code != queue.CodeApplied {
			t.Fatalf("首次 Claim 失败: %+v", result)
		}
		expire := queue.Command{Kind: queue.CmdExpire, QueueUID: s.identity.Scope.QueueUID, PartitionUID: s.identity.Scope.PartitionUID, EntryID: published.EntryID, Expire: &queue.ExpireInput{TokenHash: oldHash, ExpectedRevision: 1, RetryDelay: time.Second, NextRetryGeneration: 1}}
		if result := stateApply(t, s, b, 4, expire); result.Code != queue.CodeApplied {
			t.Fatalf("旧租约 Expire 失败: %+v", result)
		}
		ready := queue.Command{Kind: queue.CmdRetryReady, QueueUID: s.identity.Scope.QueueUID, PartitionUID: s.identity.Scope.PartitionUID, EntryID: published.EntryID, RetryReady: &queue.RetryReadyInput{ExpectedRetryGeneration: 1}}
		readyResult := stateApply(t, s, b, 5, ready)
		if readyResult.Code != queue.CodeApplied {
			t.Fatalf("重试任务未重新就绪: %+v", readyResult)
		}
		claim = queue.Command{Kind: queue.CmdClaim, QueueUID: s.identity.Scope.QueueUID, PartitionUID: s.identity.Scope.PartitionUID, EntryID: published.EntryID, Claim: &queue.ClaimInput{ExpectedReadySequence: readyResult.AppliedPosition, TokenHash: newHash, LeaseDuration: policy.LeaseDuration}}
		if result := stateApply(t, s, b, 6, claim); result.Code != queue.CodeApplied {
			t.Fatalf("新 token Claim 失败: %+v", result)
		}
		oldRequest, err := dataquery.NewDeliveryRequest(published.EntryID, 0, oldRaw)
		if err != nil {
			t.Fatal(err)
		}
		newRequest, err := dataquery.NewDeliveryRequest(published.EntryID, 0, newRaw)
		if err != nil {
			t.Fatal(err)
		}
		_, _, oldView, err := s.QueryData(oldRequest.Query())
		if err != nil {
			t.Fatalf("旧 token 查询失败: %v", err)
		}
		_, _, newView, err := s.QueryData(newRequest.Query())
		if err != nil {
			t.Fatalf("新 token 查询失败: %v", err)
		}
		if oldView.Delivery == nil || oldView.Delivery.State != dataquery.DeliveryInactiveOrResultNotRetained || oldView.Delivery.DeliveryCount != 0 || newView.Delivery == nil || newView.Delivery.State != dataquery.DeliveryActive || newView.Delivery.LeaseRevision != 1 {
			t.Fatalf("新 Claim 未隔离旧 token：old=%+v new=%+v", oldView.Delivery, newView.Delivery)
		}
	})
}
