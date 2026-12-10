package storage

import (
	"testing"

	"github.com/dong123444/RivetMQ/internal/queue"
	"go.etcd.io/raft/v3/raftpb"
)

func TestCommittedViewBatchHistoricalDuplicates(t *testing.T) {
	s, b := stateFixture(t)
	id := stateApply(t, s, b, 2, statePublish()).EntryID
	stateApply(t, s, b, 3, queue.Command{Kind: queue.CmdClaim, QueueUID: s.identity.Scope.QueueUID, PartitionUID: s.identity.Scope.PartitionUID, EntryID: id, Claim: &queue.ClaimInput{ExpectedReadySequence: id.Position, TokenHash: queue.TokenHash{3}, LeaseDuration: statePublish().Publish.Policy.LeaseDuration}})
	item := queue.RenewBatchItem{EntryID: id, Input: queue.RenewInput{TokenHash: queue.TokenHash{3}, ExpectedRevision: 1, LeaseDuration: statePublish().Publish.Policy.LeaseDuration}}
	if _, err := applyKernelBatchCommand(s, raftpb.Entry{Index: 4, Term: 1}, queue.BatchCommand{Kind: queue.CmdRenewBatch, QueueUID: s.identity.Scope.QueueUID, PartitionUID: s.identity.Scope.PartitionUID, Renew: &queue.RenewBatchInput{Items: []queue.RenewBatchItem{item, item}}}, b); err != nil {
		t.Fatal(err)
	}
	assertCommittedViewMatchesNative(t, s)
	ack := queue.ACKBatchItem{EntryID: id, TokenHash: queue.TokenHash{3}}
	for index := uint64(5); index <= 6; index++ {
		if _, err := applyKernelBatchCommand(s, raftpb.Entry{Index: index, Term: 1}, queue.BatchCommand{Kind: queue.CmdACKBatch, QueueUID: s.identity.Scope.QueueUID, PartitionUID: s.identity.Scope.PartitionUID, ACK: &queue.ACKBatchInput{Items: []queue.ACKBatchItem{ack, ack}}}, b); err != nil {
			t.Fatal(err)
		}
		assertCommittedViewMatchesNative(t, s)
	}
}

func TestBatchPublishOneIndexOrdinalsAndAtomicVisibility(t *testing.T) {
	stores := liveStoresFixture(t, DefaultBodyCatalogLimits())
	base := statePublish().Publish
	first := base.Envelope.Clone()
	first.Metadata.MessageID = "批次消息甲"
	first.Body = []byte("批次正文甲")
	second := base.Envelope.Clone()
	second.Metadata.MessageID = "批次消息乙"
	second.Body = []byte("批次正文乙")
	command := queue.BatchCommand{
		Kind:         queue.CmdPublishBatch,
		QueueUID:     validIdentity().Scope.QueueUID,
		PartitionUID: validIdentity().Scope.PartitionUID,
		Publish: &queue.PublishBatchInput{
			Envelopes: []queue.MessageEnvelope{first, second},
			Policy:    base.Policy,
		},
	}

	got, err := applyKernelBatchCommand(stores.State, raftpb.Entry{Type: raftpb.EntryNormal, Index: 2, Term: 1}, command, stores.Body)
	if err != nil {
		t.Fatalf("批量发布失败: %v", err)
	}
	if len(got.Result.Items) != 2 {
		t.Fatalf("结果数=%d，期望2", len(got.Result.Items))
	}
	for ordinal, result := range got.Result.Items {
		want := queue.Position{Index: 2, Ordinal: uint32(ordinal)}
		if result.Code != queue.CodeApplied || result.EntryID.Position != want || result.AppliedPosition != want {
			t.Fatalf("第%d项结果位置或状态错误: %+v", ordinal, result)
		}
	}

	refs := liveTaskRefs(t, stores.State)
	assertCommittedViewMatchesNative(t, stores.State)
	if len(refs) != 2 {
		t.Fatalf("同时可见的任务/正文引用数=%d，期望2", len(refs))
	}
	for ordinal, ref := range refs {
		want := queue.Position{Index: 2, Ordinal: uint32(ordinal)}
		if ref.EntryID.Position != want {
			t.Fatalf("第%d项正文引用位置错误: %+v", ordinal, ref)
		}
		if _, err := stores.Body.Read(ref); err != nil {
			t.Fatalf("第%d项正文不可读: %v", ordinal, err)
		}
	}
	meta, err := stores.State.Meta()
	if err != nil || meta.AppliedIndex != 2 {
		t.Fatalf("批次未作为单个索引应用: %+v %v", meta, err)
	}
}

func TestBatchRepeatedACKObservesEarlierItem(t *testing.T) {
	stores := liveStoresFixture(t, DefaultBodyCatalogLimits())
	published := stateApply(t, stores.State, stores.Body, 2, statePublish())
	token := queue.TokenHash{1, 2, 3}
	claim := queue.Command{
		Kind:         queue.CmdClaim,
		QueueUID:     validIdentity().Scope.QueueUID,
		PartitionUID: validIdentity().Scope.PartitionUID,
		EntryID:      published.EntryID,
		Claim: &queue.ClaimInput{
			ExpectedReadySequence: published.EntryID.Position,
			TokenHash:             token,
			LeaseDuration:         statePublish().Publish.Policy.LeaseDuration,
		},
	}
	if result, err := applyKernelCommand(stores.State, raftpb.Entry{Type: raftpb.EntryNormal, Index: 3, Term: 1}, claim, stores.Body); err != nil || result.Result.Code != queue.CodeApplied {
		t.Fatalf("旧单条Claim前置条件失败: %+v %v", result, err)
	}
	item := queue.ACKBatchItem{EntryID: published.EntryID, TokenHash: token}
	command := queue.BatchCommand{
		Kind:         queue.CmdACKBatch,
		QueueUID:     validIdentity().Scope.QueueUID,
		PartitionUID: validIdentity().Scope.PartitionUID,
		ACK:          &queue.ACKBatchInput{Items: []queue.ACKBatchItem{item, item}},
	}

	got, err := applyKernelBatchCommand(stores.State, raftpb.Entry{Type: raftpb.EntryNormal, Index: 4, Term: 1}, command, stores.Body)
	if err != nil {
		t.Fatalf("重复ACK批量结算失败: %v", err)
	}
	if len(got.Result.Items) != 2 || got.Result.Items[0].Code != queue.CodeApplied || got.Result.Items[1].Code != queue.CodeAlreadyApplied {
		t.Fatalf("后项未观察到前项ACK结果: %+v", got.Result.Items)
	}
	if got.Result.Items[0].EntryID != published.EntryID || got.Result.Items[1].EntryID != published.EntryID {
		t.Fatalf("ACK结果任务身份错误: %+v", got.Result.Items)
	}
}
