package storage

import (
	"bytes"
	"errors"
	"os"
	"testing"

	"github.com/dong123444/RivetMQ/internal/logcodec"
	"github.com/dong123444/RivetMQ/internal/queue"
	"go.etcd.io/bbolt"
	"go.etcd.io/raft/v3/raftpb"
)

func batchPublishCommand() queue.BatchCommand {
	base := statePublish().Publish
	first := base.Envelope.Clone()
	first.Metadata.MessageID = "批次根甲"
	first.Body = []byte("批次根正文甲")
	second := base.Envelope.Clone()
	second.Metadata.MessageID = "批次根乙"
	second.Body = []byte("批次根正文乙")
	return queue.BatchCommand{
		Kind:         queue.CmdPublishBatch,
		QueueUID:     validIdentity().Scope.QueueUID,
		PartitionUID: validIdentity().Scope.PartitionUID,
		Publish:      &queue.PublishBatchInput{Envelopes: []queue.MessageEnvelope{first, second}, Policy: base.Policy},
	}
}

func batchRecordBoundary(t *testing.T, command queue.BatchCommand) (uint64, uint64, uint64) {
	t.Helper()
	if len(command.Publish.Envelopes) != 2 {
		t.Fatal("跨段夹具要求恰好两个Publish")
	}
	first := uint64(bodyRecordOverhead) + uint64(len(command.Publish.Envelopes[0].Body))
	second := uint64(bodyRecordOverhead) + uint64(len(command.Publish.Envelopes[1].Body))
	gap := first + second - 1
	if first > gap || first+second <= gap {
		t.Fatalf("批次记录尺寸没有形成预期跨段边界: first=%d second=%d gap=%d", first, second, gap)
	}
	return first, second, gap
}

func legalOldPublishWithBody(t *testing.T, size int, maxMessageBytes uint32) queue.Command {
	t.Helper()
	command := statePublish()
	command.Publish.Policy.MaxMessageBytes = maxMessageBytes
	command.Publish.Envelope.Body = bytes.Repeat([]byte{11}, size)
	encodedSize, err := queue.EnvelopeEncodedSize(command.Publish.Envelope)
	if err != nil || encodedSize > uint64(maxMessageBytes) {
		t.Fatalf("旧Publish夹具不满足完整信封预算: size=%d limit=%d err=%v", encodedSize, maxMessageBytes, err)
	}
	identity := validIdentity()
	if _, err := logcodec.Encode(logcodec.Frame{
		Kind:    logcodec.KindCommand,
		Scope:   identity.Scope,
		Origin:  logcodec.Origin{ReplicaID: identity.ReplicaID, RunID: [16]byte{1}, Sequence: 1},
		Command: &command,
	}); err != nil {
		t.Fatalf("旧Publish夹具不能编码为合法v1 WAL帧: body=%d err=%v", size, err)
	}
	return command
}

func TestBatchPrepareManyRecountsWholeWrittenPrefix(t *testing.T) {
	stores := liveStoresFixture(t, DefaultBodyCatalogLimits())
	command := batchPublishCommand()
	var firstTask queue.TaskRecord
	var firstRef BodyRef
	err := stores.State.db.View(func(tx *bbolt.Tx) error {
		view := newTxView(tx, stores.State.identity)
		candidate, result, _, err := queue.ReduceBatch(view, command, queue.ApplyContext{
			QueueUID: command.QueueUID, PartitionUID: command.PartitionUID, Position: queue.Position{Index: 2},
		})
		if err != nil {
			return err
		}
		if len(candidate.TaskWrites) != 2 || len(result.Items) != 2 {
			return errors.New("测试批次候选数量错误")
		}
		for _, task := range candidate.TaskWrites {
			if task.ID == result.Items[0].EntryID {
				firstTask = task
				break
			}
		}
		if firstTask.ID != result.Items[0].EntryID {
			return errors.New("测试候选没有第一项任务")
		}
		var appendErr error
		firstRef, appendErr = stores.Body.Append(result.Items[0].EntryID, command.Publish.Envelopes[0].Body)
		if appendErr != nil {
			return appendErr
		}
		prefix := queue.MutationBatch{TaskWrites: []queue.TaskRecord{firstTask}}
		for attempt := 0; attempt < 2; attempt++ {
			plan, prepareErr := stores.State.liveRoots.prepareMany(tx, prefix, []BodyRef{firstRef})
			if prepareErr != nil {
				return prepareErr
			}
			if plan.counts[firstRef.SegmentID] != 1 {
				return errors.New("重复准备前缀时增加了已提交计数")
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if liveRootCount(t, stores.State.liveRoots, firstRef.SegmentID) != 0 {
		t.Fatal("事务提交前改写了已提交根计数")
	}
	members, err := stores.Catalog.Members(stores.State.liveRoots.active)
	if err != nil || len(members) != 1 || members[0] != firstRef.SegmentID {
		t.Fatalf("已写前缀段没有进入active保护: %v %v", members, err)
	}
	_ = firstTask
}

func TestBatchPrepareManyRejectsMissingDuplicateAndExtraRefs(t *testing.T) {
	stores := liveStoresFixture(t, DefaultBodyCatalogLimits())
	command := batchPublishCommand()
	err := stores.State.db.View(func(tx *bbolt.Tx) error {
		view := newTxView(tx, stores.State.identity)
		candidate, result, _, err := queue.ReduceBatch(view, command, queue.ApplyContext{
			QueueUID: command.QueueUID, PartitionUID: command.PartitionUID, Position: queue.Position{Index: 2},
		})
		if err != nil {
			return err
		}
		ref, err := stores.Body.Append(result.Items[0].EntryID, command.Publish.Envelopes[0].Body)
		if err != nil {
			return err
		}
		var firstTask queue.TaskRecord
		for _, task := range candidate.TaskWrites {
			if task.ID == result.Items[0].EntryID {
				firstTask = task
				break
			}
		}
		if firstTask.ID != result.Items[0].EntryID {
			return errors.New("测试候选没有第一项任务")
		}
		prefix := queue.MutationBatch{TaskWrites: []queue.TaskRecord{firstTask}}
		if _, err = stores.State.liveRoots.prepareMany(tx, prefix, nil); err == nil {
			return errors.New("缺失正文引用仍被接受")
		}
		if _, err = stores.State.liveRoots.prepareMany(tx, prefix, []BodyRef{ref, ref}); err == nil {
			return errors.New("重复正文引用仍被接受")
		}
		extra := ref
		extra.EntryID.Position.Ordinal = 1
		if _, err = stores.State.liveRoots.prepareMany(tx, prefix, []BodyRef{ref, extra}); err == nil {
			return errors.New("没有对应任务的额外正文引用仍被接受")
		}
		badChecksum := ref
		badChecksum.Checksum[0] ^= 1
		if _, err = stores.State.liveRoots.prepareMany(tx, prefix, []BodyRef{badChecksum}); err == nil {
			return errors.New("校验和错误的正文引用仍被接受")
		}
		badLength := ref
		badLength.Length++
		if _, err = stores.State.liveRoots.prepareMany(tx, prefix, []BodyRef{badLength}); err == nil {
			return errors.New("长度错误的正文引用仍被接受")
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if stores.Catalog.Stats().Blocked {
		t.Fatal("拒绝无效前缀时不应伪报为未知原生故障")
	}
}

func TestBatchPrepareFailureRetainsCrossSegmentPrefixAndGuard(t *testing.T) {
	limits := DefaultBodyCatalogLimits()
	limits.MembersPerProtection = 1
	stores := liveStoresFixture(t, limits)
	large := bytes.Repeat([]byte{7}, maxBodyBytes)
	for i := 0; i < 7; i++ {
		if _, err := stores.Body.Append(queue.EntryID{PartitionUID: validIdentity().Scope.PartitionUID, Position: queue.Position{Index: uint64(100 + i)}}, large); err != nil {
			t.Fatal(err)
		}
	}
	command := batchPublishCommand()
	_, _, gap := batchRecordBoundary(t, command)
	remaining := uint64(bodySegmentTarget) - stores.Body.offset
	padding := remaining - uint64(bodyRecordOverhead) - gap
	if _, err := stores.Body.Append(queue.EntryID{PartitionUID: validIdentity().Scope.PartitionUID, Position: queue.Position{Index: 200}}, bytes.Repeat([]byte{8}, int(padding))); err != nil {
		t.Fatal(err)
	}
	if stores.Body.offset != uint64(bodySegmentTarget)-gap {
		t.Fatalf("测试没有把真实正文段填到预期边界: offset=%d gap=%d", stores.Body.offset, gap)
	}
	oldSID := stores.Body.segmentID

	_, err := applyKernelBatchCommand(stores.State, raftpb.Entry{Type: raftpb.EntryNormal, Index: 2, Term: 1}, command, stores.Body)
	if !errors.Is(err, ErrBodyCatalogLimit) || !stores.Catalog.Stats().Blocked {
		t.Fatalf("跨段prepare容量故障没有停用并保留guard: %v %+v", err, stores.Catalog.Stats())
	}
	meta, metaErr := stores.State.Meta()
	if metaErr != nil || meta.AppliedIndex != 1 || len(liveTaskRefs(t, stores.State)) != 0 {
		t.Fatalf("失败批次仍部分提交: %+v %v refs=%d", meta, metaErr, len(liveTaskRefs(t, stores.State)))
	}
	active, membersErr := stores.Catalog.Members(stores.State.liveRoots.active)
	writer, writerErr := stores.Catalog.Members(stores.State.liveRoots.writer)
	if membersErr != nil || writerErr != nil || len(active) != 1 || active[0] != oldSID || len(writer) != 1 || writer[0] == oldSID {
		t.Fatalf("跨段失败未保留前缀段与当前writer guard: active=%v writer=%v errors=%v/%v", active, writer, membersErr, writerErr)
	}
}

func TestBatchAppendAndCommitFailuresAreAtomicAndKeepGuard(t *testing.T) {
	t.Run("second body append", func(t *testing.T) {
		stores := liveStoresFixture(t, DefaultBodyCatalogLimits())
		cause := errors.New("第二条正文追加故障")
		appends := 0
		stores.Body.hook = func(point Point) error {
			if point == AfterBodyAppend {
				appends++
				if appends == 2 {
					return cause
				}
			}
			return nil
		}
		_, err := applyKernelBatchCommand(stores.State, raftpb.Entry{Type: raftpb.EntryNormal, Index: 2, Term: 1}, batchPublishCommand(), stores.Body)
		assertBatchFailureState(t, stores, cause, err, 1, 0)
		if appends != 2 {
			t.Fatalf("故障前正文追加次数=%d，期望2", appends)
		}
	})

	for _, point := range []Point{BeforeDBCommit, AfterDBCommit} {
		t.Run(string(point), func(t *testing.T) {
			stores := liveStoresFixture(t, DefaultBodyCatalogLimits())
			cause := errors.New("批量数据库提交故障")
			stores.State.hook = func(got Point) error {
				if got == point {
					return cause
				}
				return nil
			}
			_, err := applyKernelBatchCommand(stores.State, raftpb.Entry{Type: raftpb.EntryNormal, Index: 2, Term: 1}, batchPublishCommand(), stores.Body)
			wantIndex, wantTasks := uint64(1), 0
			if point == AfterDBCommit {
				wantIndex, wantTasks = 2, 2
			}
			assertBatchFailureState(t, stores, cause, err, wantIndex, wantTasks)
		})
	}

	t.Run("finish root failure", func(t *testing.T) {
		stores := liveStoresFixture(t, DefaultBodyCatalogLimits())
		stores.State.hook = func(point Point) error {
			if point == AfterDBCommit {
				return stores.Catalog.Freeze(stores.State.liveRoots.active)
			}
			return nil
		}
		_, err := applyKernelBatchCommand(stores.State, raftpb.Entry{Type: raftpb.EntryNormal, Index: 2, Term: 1}, batchPublishCommand(), stores.Body)
		if !errors.Is(err, ErrBodyCatalogHeld) || !stores.Catalog.Stats().Blocked {
			t.Fatalf("finish失败未停用并保留guard: %v %+v", err, stores.Catalog.Stats())
		}
		meta, metaErr := stores.State.Meta()
		refs := liveTaskRefs(t, stores.State)
		if metaErr != nil || meta.AppliedIndex != 2 || len(refs) != 2 || liveRootCount(t, stores.State.liveRoots, refs[0].SegmentID) != 0 {
			t.Fatalf("finish失败后提交事实或未收敛计数错误: meta=%+v err=%v refs=%d", meta, metaErr, len(refs))
		}
		active, activeErr := stores.Catalog.Members(stores.State.liveRoots.active)
		writer, writerErr := stores.Catalog.Members(stores.State.liveRoots.writer)
		if activeErr != nil || writerErr != nil || len(active) == 0 || len(writer) == 0 {
			t.Fatalf("finish失败后根保护没有保留: active=%v writer=%v errors=%v/%v", active, writer, activeErr, writerErr)
		}
	})
}

func assertBatchFailureState(t *testing.T, stores CatalogStores, cause, err error, wantIndex uint64, wantTasks int) {
	t.Helper()
	if !errors.Is(err, cause) || !stores.Catalog.Stats().Blocked {
		t.Fatalf("失败未保留cause并阻止GC: %v %+v", err, stores.Catalog.Stats())
	}
	meta, metaErr := stores.State.Meta()
	refs := liveTaskRefs(t, stores.State)
	if metaErr != nil || meta.AppliedIndex != wantIndex || len(refs) != wantTasks {
		t.Fatalf("失败后状态不符合事务可见性: meta=%+v err=%v refs=%d", meta, metaErr, len(refs))
	}
	entries, readErr := os.ReadDir(stores.Body.dir)
	if readErr != nil || len(entries) == 0 {
		t.Fatalf("物理正文前缀被删除或不可确认: entries=%d err=%v", len(entries), readErr)
	}
	active, activeErr := stores.Catalog.Members(stores.State.liveRoots.active)
	writer, writerErr := stores.Catalog.Members(stores.State.liveRoots.writer)
	if activeErr != nil || writerErr != nil || len(active) == 0 || len(writer) == 0 {
		t.Fatalf("失败后active/writer guard没有保留: active=%v writer=%v errors=%v/%v", active, writer, activeErr, writerErr)
	}
}

func TestBatchPublishReal64MiBSegmentBoundaryProtectsPrefixBeforeNextAppend(t *testing.T) {
	stores := liveStoresFixture(t, DefaultBodyCatalogLimits())
	batch := batchPublishCommand()
	firstSize, secondSize, gap := batchRecordBoundary(t, batch)
	fillSize := maxBodyBytes / 2
	policyLimit := uint32(fillSize + 1024)
	targetOffset := uint64(bodySegmentTarget) - gap
	for stores.Body.offset+uint64(bodyRecordOverhead+fillSize) < targetOffset {
		index := uint64(len(liveTaskRefs(t, stores.State)) + 2)
		command := legalOldPublishWithBody(t, fillSize, policyLimit)
		if result := stateApply(t, stores.State, stores.Body, index, command); result.Code != queue.CodeApplied {
			t.Fatalf("合法旧Publish %d 被拒绝: %+v", index, result)
		}
	}
	paddingSize := targetOffset - stores.Body.offset - uint64(bodyRecordOverhead)
	padding := legalOldPublishWithBody(t, int(paddingSize), policyLimit)
	paddingIndex := uint64(len(liveTaskRefs(t, stores.State)) + 2)
	if result := stateApply(t, stores.State, stores.Body, paddingIndex, padding); result.Code != queue.CodeApplied {
		t.Fatalf("边界填充旧Publish被拒绝: %+v", result)
	}
	oldSID := stores.Body.segmentID
	if stores.Body.offset != uint64(bodySegmentTarget)-gap {
		t.Fatalf("旧合法数据未真实填充至段边界: offset=%d gap=%d records=%d/%d", stores.Body.offset, gap, firstSize, secondSize)
	}
	oldRefs := liveTaskRefs(t, stores.State)
	if len(oldRefs) < 2 || len(oldRefs) > 256 {
		t.Fatalf("旧段清理前任务数=%d，期望在2到256之间", len(oldRefs))
	}
	meta, err := stores.State.Meta()
	if err != nil {
		t.Fatal(err)
	}
	nextIndex := meta.AppliedIndex + 1
	for _, ref := range oldRefs {
		nextIndex = liveClaimACK(t, stores, nextIndex, ref.EntryID)
	}
	prune := queue.Command{
		Kind: queue.CmdPruneTerminalReceipts, QueueUID: validIdentity().Scope.QueueUID,
		PartitionUID: validIdentity().Scope.PartitionUID,
		Prune:        &queue.PruneInput{ExpectedWatermark: 0, Through: queue.RetentionSequence(len(oldRefs))},
	}
	if result := stateApply(t, stores.State, stores.Body, nextIndex, prune); result.Code != queue.CodeApplied {
		t.Fatalf("合法旧终态收据批量Prune被拒绝: %+v", result)
	}
	nextIndex++
	if refs := liveTaskRefs(t, stores.State); len(refs) != 0 {
		t.Fatalf("合法旧任务清理后仍可见%d项", len(refs))
	}
	stores.State.liveRoots.mu.Lock()
	remainingCounts := len(stores.State.liveRoots.counts)
	stores.State.liveRoots.mu.Unlock()
	activeBefore, activeErr := stores.Catalog.Members(stores.State.liveRoots.active)
	writerBefore, writerErr := stores.Catalog.Members(stores.State.liveRoots.writer)
	if remainingCounts != 0 || activeErr != nil || writerErr != nil || len(activeBefore) != 0 || len(writerBefore) != 1 || writerBefore[0] != oldSID {
		t.Fatalf("旧任务清理后根状态不符合跨段前提: counts=%d active=%v writer=%v errors=%v/%v", remainingCounts, activeBefore, writerBefore, activeErr, writerErr)
	}
	if stores.Body.offset != uint64(bodySegmentTarget)-gap {
		t.Fatalf("清理旧任务意外改变真实段尾: offset=%d gap=%d", stores.Body.offset, gap)
	}

	var appends int
	var prefixProtected bool
	stores.Body.hook = func(point Point) error {
		if point != BeforeBodyAppend {
			return nil
		}
		appends++
		if appends == 1 {
			members, err := stores.Catalog.Members(stores.State.liveRoots.active)
			if err != nil {
				return err
			}
			if len(members) != 0 {
				return errors.New("首条批次正文追加前active根应为空")
			}
		}
		if appends == 2 {
			members, err := stores.Catalog.Members(stores.State.liveRoots.active)
			if err != nil {
				return err
			}
			prefixProtected = len(members) == 1 && members[0] == oldSID
			if !prefixProtected {
				return errors.New("第二次Append之前未保护首个批次正文段")
			}
		}
		return nil
	}
	if _, err := applyKernelBatchCommand(stores.State, raftpb.Entry{Type: raftpb.EntryNormal, Index: nextIndex, Term: 1}, batch, stores.Body); err != nil {
		t.Fatal(err)
	}
	if appends != 2 || !prefixProtected {
		t.Fatalf("跨段前缀保护检查未执行: appends=%d protected=%v", appends, prefixProtected)
	}
	refs := liveTaskRefs(t, stores.State)
	if len(refs) != 2 || refs[0].SegmentID != oldSID || refs[1].SegmentID == oldSID {
		t.Fatalf("新批次没有在真实轮转前后写入两段: %v", refs)
	}
	if liveRootCount(t, stores.State.liveRoots, oldSID) != 1 || liveRootCount(t, stores.State.liveRoots, refs[1].SegmentID) != 1 {
		t.Fatal("跨段提交后的段引用计数不精确")
	}
}
