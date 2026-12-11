package node

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/url"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	apiv1 "github.com/dong123444/RivetMQ/api/rivetmq/api/v1"
	"github.com/dong123444/RivetMQ/internal/apicontract"
	"github.com/dong123444/RivetMQ/internal/auth"
	"github.com/dong123444/RivetMQ/internal/metaraft"
	"github.com/dong123444/RivetMQ/internal/metastore"
	"github.com/dong123444/RivetMQ/internal/partition"
	"github.com/dong123444/RivetMQ/internal/queue"
	"github.com/dong123444/RivetMQ/internal/raftplane"
	"github.com/dong123444/RivetMQ/internal/storage"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestPublicOwnerStatusMapsTransientOwnerAndContextErrors(t *testing.T) {
	for _, test := range []struct {
		name string
		err  error
		want codes.Code
	}{
		{name: "meta-not-leader", err: metaraft.ErrNotLeader, want: codes.Unavailable},
		{name: "meta-closed", err: metaraft.ErrClosed, want: codes.Unavailable},
		{name: "meta-not-admitted", err: metaraft.ErrNotAdmitted, want: codes.Unavailable},
		{name: "partition-stopped-before-admission", err: partition.ErrStopped, want: codes.Unavailable},
		{name: "service-sealed-before-admission", err: auth.ErrServiceSealed, want: codes.Unavailable},
		{name: "external-not-ready", err: ErrExternalNotReady, want: codes.Unavailable},
		{name: "context-canceled", err: context.Canceled, want: codes.Canceled},
		{name: "context-deadline", err: context.DeadlineExceeded, want: codes.DeadlineExceeded},
		{name: "claim-active-budget", err: partition.ErrClaimOverloaded, want: codes.ResourceExhausted},
		{name: "claim-waiter-limit", err: partition.ErrTooManyClaimWaiters, want: codes.ResourceExhausted},
		{name: "meta-handler-capacity", err: raftplane.ErrHandlerCapacity, want: codes.ResourceExhausted},
		{name: "meta-route-unavailable", err: errors.Join(raftplane.ErrQueueRouteUnavailable, metaraft.ErrUnknown), want: codes.Unavailable},
		{name: "meta-remote-eof", err: &url.Error{Op: "Post", Err: io.EOF}, want: codes.Unavailable},
	} {
		t.Run(test.name, func(t *testing.T) {
			wrapped := fmt.Errorf("private owner detail: %w", test.err)
			got := publicOwnerStatus(wrapped)
			if status.Code(got) != test.want {
				t.Fatalf("publicOwnerStatus(%s) code=%s, want %s: %v", test.name, status.Code(got), test.want, got)
			}
			if status.Convert(got).Message() == "" || status.Convert(got).Message() == wrapped.Error() {
				t.Fatalf("owner 内部错误不应原样泄漏给客户端: %v", got)
			}
		})
	}
}

func TestReadPublicQueueDataRouteRetriesOnlyTransientReads(t *testing.T) {
	for _, tc := range []struct {
		name    string
		returns []error
		cancel  bool
		want    error
	}{
		{name: "recovers", returns: []error{raftplane.ErrHandlerCapacity, raftplane.ErrHandlerCapacity, nil}},
		{name: "remote-eof-recovers", returns: []error{&url.Error{Op: "Post", Err: io.EOF}, nil}},
		{name: "local-meta-leader-changed", returns: []error{metaraft.ErrNotLeader, nil}},
		{name: "local-meta-read-capacity", returns: []error{metaraft.ErrResourceBlocked, nil}},
		{name: "local-meta-read-lost-its-quorum", returns: []error{metaraft.ErrUnknown, nil}},
		{name: "remote-meta-route-unavailable", returns: []error{raftplane.ErrQueueRouteUnavailable, nil}},
		{name: "local-meta-read-retry-budget", returns: []error{metaraft.ErrUnknown, metaraft.ErrUnknown, metaraft.ErrUnknown, metaraft.ErrUnknown}, want: raftplane.ErrQueueRouteUnavailable},
		{name: "limited", returns: []error{raftplane.ErrHandlerCapacity, raftplane.ErrHandlerCapacity, raftplane.ErrHandlerCapacity, raftplane.ErrHandlerCapacity}, want: raftplane.ErrHandlerCapacity},
		{name: "permission-error", returns: []error{auth.ErrPermissionDenied}, want: auth.ErrPermissionDenied},
		{name: "local-eof", returns: []error{io.EOF}, want: io.EOF},
		{name: "canceled", returns: []error{raftplane.ErrHandlerCapacity}, cancel: true, want: context.Canceled},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			nonces := make(map[[16]byte]bool)
			calls := 0
			proof, err := readPublicQueueDataRoute(ctx, "queue-test", func(readCtx context.Context, query metastore.Query, nonce [16]byte) (metaraft.ReadProof, error) {
				if readCtx != ctx || query.Kind != metastore.QueryQueueDataRoute || query.QueueUID != "queue-test" || nonce == ([16]byte{}) || nonces[nonce] || calls >= len(tc.returns) {
					t.Fatal("重试改变了读取范围、预算或复用了请求标识")
				}
				nonces[nonce] = true
				err := tc.returns[calls]
				calls++
				if tc.cancel {
					cancel()
				}
				return metaraft.ReadProof{ReadIndex: uint64(calls)}, err
			})
			if !errors.Is(err, tc.want) || calls != len(tc.returns) || (err == nil && proof.ReadIndex != uint64(calls)) {
				t.Fatalf("拓扑读取结果不符: calls=%d index=%d err=%v", calls, proof.ReadIndex, err)
			}
		})
	}
}

func TestPublicTopologyBatchSealsBeforeReadAndIgnoresIndividualCancellation(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	firstCtx, cancelFirst := context.WithCancel(ctx)
	defer cancelFirst()
	var reads publicTopologyReads
	const uid = queue.QueueUID("queue-cohort")
	started := make(chan uint64, 2)
	release := make(chan struct{})
	defer close(release)
	var calls atomic.Uint64
	fetch := func(readCtx context.Context) (metaraft.ReadProof, error) {
		index := calls.Add(1)
		started <- index
		if index == 1 {
			select {
			case <-release:
			case <-readCtx.Done():
				return metaraft.ReadProof{}, readCtx.Err()
			}
		}
		return metaraft.ReadProof{ReadIndex: index}, nil
	}
	type answer struct {
		index uint64
		err   error
	}
	start := func(waitCtx context.Context, collect bool) <-chan answer {
		ch := make(chan answer, 1)
		go func() {
			proof, err := reads.read(waitCtx, ctx, uid, collect, 100*time.Millisecond, fetch)
			ch <- answer{proof.ReadIndex, err}
		}()
		return ch
	}
	first, second := start(firstCtx, true), start(ctx, true)
	select {
	case index := <-started:
		if index != 1 {
			t.Fatalf("首次读取的序号是 %d", index)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	cancelFirst()
	if got := <-first; !errors.Is(got.err, context.Canceled) {
		t.Fatalf("应只取消第一个调用者: %+v", got)
	}
	// 这次发布在前一组已经发出后到达，必须直接执行新的读取。
	late := start(ctx, false)
	if got := <-late; got.err != nil || got.index != 2 {
		t.Fatalf("后到请求拿到了早一组的读取: %+v", got)
	}
	if calls.Load() != 2 {
		t.Fatalf("相邻请求未合并: reads=%d", calls.Load())
	}
	select {
	case got := <-second:
		t.Fatalf("仍在等待的请求不应被提前取消: %+v", got)
	default:
	}
	release <- struct{}{}
	if got := <-second; got.err != nil || got.index != 1 {
		t.Fatalf("相邻请求未收到已核验结果: %+v", got)
	}
}

func TestPublicProposalResultMapsPreAdmissionMetadataUnavailable(t *testing.T) {
	target := apicontract.Target{ClusterUID: "cluster-public-review", QueueUID: "queue-public-review", PartitionUID: "partition-public-review", PlacementEpoch: 3}
	var runtime Runtime

	result, err := runtime.publicProposalResult(context.Background(), partition.Proposal{}, partition.ErrMetadataUnavailable, target)
	if err != nil || result == nil || result.GetCode() != apiv1.ResultCode_RESULT_CODE_METADATA_UNAVAILABLE {
		t.Fatalf("接纳前策略元数据不可用必须返回 typed rejection：result=%+v err=%v", result, err)
	}
	if result.GetTarget().GetClusterUid() != string(target.ClusterUID) || result.GetTarget().GetQueueUid() != string(target.QueueUID) ||
		result.GetTarget().GetPartitionUid() != string(target.PartitionUID) || result.GetTarget().GetPlacementEpoch() != target.PlacementEpoch {
		t.Fatalf("metadata unavailable rejection 未保留完整 target：%+v", result.GetTarget())
	}
	for _, cause := range []error{partition.ErrMetadataUnavailable, ErrCreationProof} {
		result, err := runtime.publicProposalResult(context.Background(), partition.Proposal{}, cause, target)
		if err != nil || result == nil || result.GetCode() != apiv1.ResultCode_RESULT_CODE_METADATA_UNAVAILABLE || result.GetTarget().GetPartitionUid() != string(target.PartitionUID) {
			t.Fatalf("接纳前的元数据/创建证明未就绪须保持完整 typed rejection: cause=%T result=%+v err=%v", cause, result, err)
		}
	}
}

func TestPublicProposalResultPrioritizesUnknownAndCompletion(t *testing.T) {
	target := apicontract.Target{ClusterUID: "cluster-public-review", QueueUID: "queue-public-review", PartitionUID: "partition-public-review", PlacementEpoch: 3}
	var runtime Runtime

	unknown, err := runtime.publicProposalResult(context.Background(), partition.Proposal{}, errors.Join(partition.ErrUnknown, partition.ErrMetadataUnavailable), target)
	if err != nil || unknown == nil || unknown.GetCode() != apiv1.ResultCode_RESULT_CODE_OUTCOME_UNKNOWN {
		t.Fatalf("ErrUnknown 必须优先于策略元数据错误：result=%+v err=%v", unknown, err)
	}
	unknownCreation, err := runtime.publicProposalResult(context.Background(), partition.Proposal{}, errors.Join(partition.ErrUnknown, ErrCreationProof), target)
	if err != nil || unknownCreation == nil || unknownCreation.GetCode() != apiv1.ResultCode_RESULT_CODE_OUTCOME_UNKNOWN {
		t.Fatalf("ErrUnknown 必须优先于创建证明状态：result=%+v err=%v", unknownCreation, err)
	}

	appliedDone := make(chan partition.Outcome, 1)
	appliedDone <- partition.Outcome{Result: queue.Result{Code: queue.CodeApplied, AppliedPosition: queue.Position{Index: 9}}}
	applied, err := runtime.publicProposalResult(context.Background(), partition.Proposal{Done: appliedDone}, partition.ErrMetadataUnavailable, target)
	if err != nil || applied == nil || applied.GetCode() != apiv1.ResultCode_RESULT_CODE_APPLIED || applied.GetAppliedPosition().GetIndex() != 9 {
		t.Fatalf("Done 存在时 proposeErr 不能把已完成结果降级：result=%+v err=%v", applied, err)
	}

	unknownDone := make(chan partition.Outcome, 1)
	unknownDone <- partition.Outcome{Err: errors.Join(partition.ErrUnknown, partition.ErrMetadataUnavailable)}
	completedUnknown, err := runtime.publicProposalResult(context.Background(), partition.Proposal{Done: unknownDone}, partition.ErrMetadataUnavailable, target)
	if err != nil || completedUnknown == nil || completedUnknown.GetCode() != apiv1.ResultCode_RESULT_CODE_OUTCOME_UNKNOWN {
		t.Fatalf("Done 中的未知 completion 必须保持 UNKNOWN：result=%+v err=%v", completedUnknown, err)
	}
}

func TestPublicBatchProposalResultsMapsMetadataUnavailableAndPreservesCompletion(t *testing.T) {
	target := apicontract.Target{ClusterUID: "cluster-public-review", QueueUID: "queue-public-review", PartitionUID: "partition-public-review", PlacementEpoch: 3}
	var runtime Runtime
	const count = 3

	rejected, err := runtime.publicBatchProposalResults(context.Background(), partition.BatchProposal{}, partition.ErrMetadataUnavailable, target, count)
	if err != nil || len(rejected) != count {
		t.Fatalf("接纳前批次策略元数据不可用必须保留结果数量：count=%d err=%v", len(rejected), err)
	}
	creationRejected, err := runtime.publicBatchProposalResults(context.Background(), partition.BatchProposal{}, ErrCreationProof, target, count)
	if err != nil || len(creationRejected) != count {
		t.Fatalf("接纳前创建证明不可用须保留批次长度：count=%d err=%v", len(creationRejected), err)
	}
	for i, result := range creationRejected {
		if result == nil || result.GetCode() != apiv1.ResultCode_RESULT_CODE_METADATA_UNAVAILABLE || result.GetTarget().GetPartitionUid() != string(target.PartitionUID) {
			t.Fatalf("创建证明 rejection 未保留批次目标 index=%d: %+v", i, result)
		}
	}
	for i, result := range rejected {
		if result == nil || result.GetCode() != apiv1.ResultCode_RESULT_CODE_METADATA_UNAVAILABLE || result.GetTarget().GetClusterUid() != string(target.ClusterUID) ||
			result.GetTarget().GetQueueUid() != string(target.QueueUID) || result.GetTarget().GetPartitionUid() != string(target.PartitionUID) ||
			result.GetTarget().GetPlacementEpoch() != target.PlacementEpoch {
			t.Fatalf("metadata rejection 未保留批次顺序/目标 index=%d: %+v", i, result)
		}
	}

	unknown, err := runtime.publicBatchProposalResults(context.Background(), partition.BatchProposal{}, errors.Join(partition.ErrUnknown, partition.ErrMetadataUnavailable), target, count)
	if err != nil || len(unknown) != count {
		t.Fatalf("未知结果必须保留批次数量：count=%d err=%v", len(unknown), err)
	}
	for i, result := range unknown {
		if result == nil || result.GetCode() != apiv1.ResultCode_RESULT_CODE_OUTCOME_UNKNOWN || result.GetTarget().GetPartitionUid() != string(target.PartitionUID) {
			t.Fatalf("ErrUnknown 未优先并保留批次目标 index=%d: %+v", i, result)
		}
	}

	appliedDone := make(chan partition.BatchOutcome, 1)
	appliedItems := make([]queue.Result, count)
	for i := range appliedItems {
		appliedItems[i] = queue.Result{Code: queue.CodeApplied, AppliedPosition: queue.Position{Index: 12, Ordinal: uint32(i)}}
	}
	appliedDone <- partition.BatchOutcome{Result: queue.BatchResult{Items: appliedItems}}
	applied, err := runtime.publicBatchProposalResults(context.Background(), partition.BatchProposal{Done: appliedDone}, partition.ErrMetadataUnavailable, target, count)
	if err != nil || len(applied) != count {
		t.Fatalf("Done 存在时批次不得降级为前置拒绝：count=%d err=%v", len(applied), err)
	}
	for i, result := range applied {
		if result == nil || result.GetCode() != apiv1.ResultCode_RESULT_CODE_APPLIED || result.GetAppliedPosition().GetOrdinal() != uint32(i) {
			t.Fatalf("批次 completion 顺序/ordinal 未保留 index=%d: %+v", i, result)
		}
	}

	unknownDone := make(chan partition.BatchOutcome, 1)
	unknownDone <- partition.BatchOutcome{Err: errors.Join(partition.ErrUnknown, partition.ErrMetadataUnavailable)}
	completedUnknown, err := runtime.publicBatchProposalResults(context.Background(), partition.BatchProposal{Done: unknownDone}, partition.ErrMetadataUnavailable, target, count)
	if err != nil || len(completedUnknown) != count {
		t.Fatalf("UNKNOWN completion 必须保留批次数量：count=%d err=%v", len(completedUnknown), err)
	}
	for i, result := range completedUnknown {
		if result == nil || result.GetCode() != apiv1.ResultCode_RESULT_CODE_OUTCOME_UNKNOWN || result.GetTarget().GetPartitionUid() != string(target.PartitionUID) {
			t.Fatalf("UNKNOWN completion 未保留批次目标 index=%d: %+v", i, result)
		}
	}
}

func TestAdminMapsMetadataUnavailableToNotReady(t *testing.T) {
	if got := adminOperationCodeFromQueue(apiv1.ResultCode_RESULT_CODE_METADATA_UNAVAILABLE); got != apiv1.AdminOperationCode_ADMIN_OPERATION_CODE_NOT_READY {
		t.Fatalf("Meta metadata unavailable 应映射为 Admin NOT_READY，得到 %s", got)
	}
}

func TestPublicProposeReturnsUnknownWhenAcceptedReplyIsCanceled(t *testing.T) {
	entered, release, arm := installPublicCompletionHook(t)
	defer release()
	f := newPublicRuntimeFixture(t)
	wireTarget := createPublicTestQueue(t, f)
	session := f.adminSession(t)
	target, err := apicontract.NormalizeQueueTarget(&wireTarget)
	if err != nil {
		t.Fatal(err)
	}
	definition, scope, err := f.runtime.resolvePublicTarget(f.ctx, session, target, queue.CmdPublish)
	if err != nil {
		t.Fatal(err)
	}
	group := f.runtime.group(scope)
	if group == nil {
		t.Fatal("真实 Data owner 不存在")
	}

	requestCtx, cancel := context.WithCancel(f.ctx)
	defer cancel()
	command := queue.Command{Kind: queue.CmdPublish, QueueUID: target.QueueUID, PartitionUID: target.PartitionUID,
		Publish: &queue.PublishInput{Envelope: queue.MessageEnvelope{Metadata: queue.EnvelopeMetadata{MessageID: "accepted-single-cancel", ProducedAt: time.Now().UTC().Format(time.RFC3339Nano)}, Body: []byte("one accepted message")}, Policy: definition.Policy}}
	returned := make(chan publicProposeAnswer, 1)
	arm()
	go func() {
		result, callErr := f.runtime.publicPropose(requestCtx, session, scope, target, command)
		returned <- publicProposeAnswer{result: result, err: callErr}
	}()
	waitPublicCompletionHook(t, f.ctx, entered)
	select {
	case got := <-returned:
		t.Fatalf("owner 尚未越过 BeforeCompletion hook，服务端不应已返回：result=%+v err=%v", got.result, got.err)
	default:
	}
	cancel()
	got := waitPublicProposeAnswer(t, f.ctx, returned)
	release()
	assertPublicMessagePositions(t, f, session, &wireTarget, []string{"accepted-single-cancel"}, []uint32{0})
	if got.err != nil || got.result == nil || got.result.GetCode() != apiv1.ResultCode_RESULT_CODE_OUTCOME_UNKNOWN {
		t.Fatalf("真实 owner 已应用命令但同步应答被取消时必须返回 typed UNKNOWN：result=%+v err=%v", got.result, got.err)
	}
}

func TestPublicBatchProposePreservesAppliedOrUnknownAfterAcceptedCancellation(t *testing.T) {
	entered, release, arm := installPublicCompletionHook(t)
	defer release()
	f := newPublicRuntimeFixture(t)
	wireTarget := createPublicTestQueue(t, f)
	session := f.adminSession(t)
	target, err := apicontract.NormalizeQueueTarget(&wireTarget)
	if err != nil {
		t.Fatal(err)
	}
	definition, scope, err := f.runtime.resolvePublicTarget(f.ctx, session, target, queue.CmdPublishBatch)
	if err != nil {
		t.Fatal(err)
	}
	group := f.runtime.group(scope)
	if group == nil {
		t.Fatal("真实 Data owner 不存在")
	}

	requestCtx, cancel := context.WithCancel(f.ctx)
	defer cancel()
	messageIDs := []string{"accepted-batch-cancel-a", "accepted-batch-cancel-b"}
	envelopes := make([]queue.MessageEnvelope, len(messageIDs))
	for i, messageID := range messageIDs {
		envelopes[i] = queue.MessageEnvelope{Metadata: queue.EnvelopeMetadata{MessageID: messageID, ProducedAt: time.Now().UTC().Format(time.RFC3339Nano)}, Body: []byte(messageID)}
	}
	command := queue.BatchCommand{Kind: queue.CmdPublishBatch, QueueUID: target.QueueUID, PartitionUID: target.PartitionUID,
		Publish: &queue.PublishBatchInput{Envelopes: envelopes, Policy: definition.Policy}}
	returned := make(chan publicProposeAnswer, 1)
	arm()
	go func() {
		results, callErr := f.runtime.publicBatchPropose(requestCtx, session, scope, target, command)
		returned <- publicProposeAnswer{results: results, err: callErr}
	}()
	waitPublicCompletionHook(t, f.ctx, entered)
	select {
	case got := <-returned:
		t.Fatalf("batch owner 尚未越过 BeforeCompletion hook，服务端不应已返回：results=%+v err=%v", got.results, got.err)
	default:
	}
	cancel()
	// 批次接纳调用在 owner 回复前同步等待；释放 hook 后 completion 与已取消 context 竞争，可返回已核验的 APPLIED 或 UNKNOWN。
	release()
	got := waitPublicBatchProposeAnswer(t, f.ctx, returned)
	if got.err != nil || len(got.results) != len(messageIDs) {
		t.Fatalf("取消后的批次必须保留输入长度：results=%+v err=%v", got.results, got.err)
	}
	for i, result := range got.results {
		if result == nil || result.GetCode() != apiv1.ResultCode_RESULT_CODE_OUTCOME_UNKNOWN && result.GetCode() != apiv1.ResultCode_RESULT_CODE_APPLIED || result.GetTarget().GetQueueUid() != string(target.QueueUID) || result.GetTarget().GetPartitionUid() != string(target.PartitionUID) {
			t.Fatalf("批次结果码/顺序/目标不匹配 index=%d: %+v", i, result)
		}
		if result.GetCode() == apiv1.ResultCode_RESULT_CODE_APPLIED && (result.GetAppliedPosition() == nil || result.GetAppliedPosition().GetIndex() == 0 || result.GetAppliedPosition().GetOrdinal() != uint32(i)) {
			t.Fatalf("已知 APPLIED 批次结果缺少准确位置/序位 index=%d: %+v", i, result)
		}
	}
	assertPublicMessagePositions(t, f, session, &wireTarget, messageIDs, []uint32{0, 1})
}

func TestPublicClaimReturnsUnknownWhenAcceptedReplyIsCanceled(t *testing.T) {
	entered, release, arm := installPublicCompletionHook(t)
	defer release()
	f := newPublicRuntimeFixture(t)
	wireTarget := createPublicTestQueue(t, f)
	session := f.adminSession(t)
	target, err := apicontract.NormalizeQueueTarget(&wireTarget)
	if err != nil {
		t.Fatal(err)
	}
	definition, scope, err := f.runtime.resolvePublicTarget(f.ctx, session, target, queue.CmdPublish)
	if err != nil {
		t.Fatal(err)
	}
	messageID := "accepted-claim-cancel"
	published, err := f.runtime.publicPropose(f.ctx, session, scope, target, queue.Command{Kind: queue.CmdPublish, QueueUID: target.QueueUID, PartitionUID: target.PartitionUID,
		Publish: &queue.PublishInput{Envelope: queue.MessageEnvelope{Metadata: queue.EnvelopeMetadata{MessageID: messageID, ProducedAt: time.Now().UTC().Format(time.RFC3339Nano)}, Body: []byte("claim once")}, Policy: definition.Policy}})
	if err != nil || published == nil || published.GetCode() != apiv1.ResultCode_RESULT_CODE_APPLIED || published.GetEntryId() == nil {
		t.Fatalf("准备 Claim 的真实任务失败：result=%+v err=%v", published, err)
	}
	requestCtx, cancel := context.WithCancel(f.ctx)
	defer cancel()
	returned := make(chan publicClaimAnswer, 1)
	arm()
	go func() {
		response, callErr := f.runtime.publicClaim(requestCtx, session, &apiv1.ClaimRequest{Target: &wireTarget, MaxMessages: 1, MaxResponseBytes: 1 << 20})
		returned <- publicClaimAnswer{response: response, err: callErr}
	}()
	waitPublicCompletionHook(t, f.ctx, entered)
	cancel()
	release()
	got := waitPublicClaimAnswer(t, f.ctx, returned)
	taskResponse, err := f.runtime.publicAdminDataQuery(f.ctx, session, apiv1.Admin_GetTask_FullMethodName,
		&apiv1.GetTaskRequest{Target: &wireTarget, Consistency: apiv1.Consistency_CONSISTENCY_LINEARIZABLE, EntryId: published.GetEntryId()})
	if err != nil {
		t.Fatalf("读取唯一已发布任务失败：%v", err)
	}
	taskPage, ok := taskResponse.(*apiv1.GetTaskResponse)
	if !ok || taskPage.GetOutcome() != apiv1.QueryOutcome_QUERY_OUTCOME_OK || taskPage.GetTask() == nil || taskPage.GetTask().GetState() != apiv1.TaskState_TASK_STATE_LEASED {
		t.Fatalf("取消后任务应已被原 Claim 恰好租用一次：%+v", taskResponse)
	}
	if got.err != nil {
		t.Fatalf("已接纳 Claim 取消应返回 typed UNKNOWN，而非 RPC 错误：responseType=%T err=%v", got.response, got.err)
	}
	response, ok := got.response.(*apiv1.ClaimResponse)
	if !ok || response.GetResult() == nil || response.GetResult().GetCode() != apiv1.ResultCode_RESULT_CODE_OUTCOME_UNKNOWN || len(response.GetDeliveries()) != 0 {
		var code apiv1.ResultCode
		var deliveryCount int
		if ok {
			if response.GetResult() != nil {
				code = response.GetResult().GetCode()
			}
			deliveryCount = len(response.GetDeliveries())
		}
		t.Fatalf("已接纳 Claim 取消必须返回 UNKNOWN 且不重放 delivery：responseType=%T code=%s deliveryCount=%d", got.response, code, deliveryCount)
	}
}

func TestPublicNACKReturnsUnknownWhenAcceptedProposalFailsBeforeCompletion(t *testing.T) {
	entered, release, arm := installPublicCompletionHookWithError(t, errors.New("review injected completion failure"))
	defer release()
	f := newPublicRuntimeFixture(t)
	wireTarget := createPublicTestQueue(t, f)
	session := f.adminSession(t)
	target, err := apicontract.NormalizeQueueTarget(&wireTarget)
	if err != nil {
		t.Fatal(err)
	}
	definition, scope, err := f.runtime.resolvePublicTarget(f.ctx, session, target, queue.CmdPublish)
	if err != nil {
		t.Fatal(err)
	}
	published, err := f.runtime.publicPropose(f.ctx, session, scope, target, queue.Command{Kind: queue.CmdPublish, QueueUID: target.QueueUID, PartitionUID: target.PartitionUID,
		Publish: &queue.PublishInput{Envelope: queue.MessageEnvelope{Metadata: queue.EnvelopeMetadata{MessageID: "accepted-nack-failure", ProducedAt: time.Now().UTC().Format(time.RFC3339Nano)}, Body: []byte("nack once")}, Policy: definition.Policy}})
	if err != nil || published == nil || published.GetCode() != apiv1.ResultCode_RESULT_CODE_APPLIED || published.GetEntryId() == nil {
		t.Fatalf("准备 NACK 的真实任务失败：result=%+v err=%v", published, err)
	}
	claimResponse, err := f.runtime.publicClaim(f.ctx, session, &apiv1.ClaimRequest{Target: &wireTarget, MaxMessages: 1, MaxResponseBytes: 1 << 20})
	claim, ok := claimResponse.(*apiv1.ClaimResponse)
	if err != nil || !ok || len(claim.GetDeliveries()) != 1 {
		count := 0
		if ok {
			count = len(claim.GetDeliveries())
		}
		t.Fatalf("准备 NACK 的真实 Claim 失败：responseType=%T deliveryCount=%d err=%v", claimResponse, count, err)
	}
	delivery := claim.GetDeliveries()[0]
	request := &apiv1.NACKRequest{Target: &wireTarget, EntryId: delivery.GetEntryId(), Generation: delivery.GetGeneration(), RawToken: delivery.GetRawToken(),
		ExpectedRevision: delivery.GetLeaseRevision(), Disposition: apiv1.Disposition_DISPOSITION_PERMANENT, Reason: "review accepted failure"}
	returned := make(chan publicClaimAnswer, 1)
	arm()
	go func() {
		response, callErr := f.runtime.publicNACK(f.ctx, session, request)
		returned <- publicClaimAnswer{response: response, err: callErr}
	}()
	waitPublicCompletionHook(t, f.ctx, entered)
	release()
	got := waitPublicClaimAnswer(t, f.ctx, returned)
	if got.err != nil {
		t.Fatalf("已接纳 NACK 故障应返回 typed UNKNOWN，而非 RPC 错误：responseType=%T err=%v", got.response, got.err)
	}
	response, ok := got.response.(*apiv1.NACKResponse)
	if !ok || response.GetResult() == nil || response.GetResult().GetCode() != apiv1.ResultCode_RESULT_CODE_OUTCOME_UNKNOWN {
		var code apiv1.ResultCode
		if ok && response.GetResult() != nil {
			code = response.GetResult().GetCode()
		}
		t.Fatalf("已接纳 NACK 的 proposal 有 Done 但 completion 失败时必须保留 UNKNOWN：responseType=%T code=%s", got.response, code)
	}
}

type publicClaimAnswer struct {
	response any
	err      error
}

func waitPublicClaimAnswer(t *testing.T, ctx context.Context, answer <-chan publicClaimAnswer) publicClaimAnswer {
	t.Helper()
	select {
	case got := <-answer:
		return got
	case <-ctx.Done():
		t.Fatalf("publicClaim 没有返回：%v", ctx.Err())
		return publicClaimAnswer{}
	}
}

type publicProposeAnswer struct {
	result  *apiv1.OperationResult
	results []*apiv1.OperationResult
	err     error
}

func installPublicCompletionHook(t *testing.T) (<-chan struct{}, func(), func()) {
	return installPublicCompletionHookWithError(t, nil)
}

func installPublicCompletionHookWithError(t *testing.T, completionErr error) (<-chan struct{}, func(), func()) {
	t.Helper()
	entered := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	var armed atomic.Bool
	previous := openPartition
	openPartition = func(options partition.Options) (*partition.Runner, error) {
		if options.Identity.Scope.QueueUID != "" {
			previousHook := options.Hook
			options.Hook = func(point storage.Point) error {
				if previousHook != nil {
					if err := previousHook(point); err != nil {
						return err
					}
				}
				if point != storage.BeforeCompletion || !armed.CompareAndSwap(true, false) {
					return nil
				}
				close(entered)
				<-release
				return completionErr
			}
		}
		return previous(options)
	}
	t.Cleanup(func() {
		once.Do(func() { close(release) })
		openPartition = previous
	})
	return entered, func() { once.Do(func() { close(release) }) }, func() { armed.Store(true) }
}

func waitPublicCompletionHook(t *testing.T, ctx context.Context, entered <-chan struct{}) {
	t.Helper()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatalf("真实 owner 未命中 BeforeCompletion 接纳见证：%v", ctx.Err())
	}
}

func waitPublicProposeAnswer(t *testing.T, ctx context.Context, answer <-chan publicProposeAnswer) publicProposeAnswer {
	t.Helper()
	select {
	case got := <-answer:
		return got
	case <-ctx.Done():
		t.Fatalf("publicPropose 没有返回：%v", ctx.Err())
		return publicProposeAnswer{}
	}
}

func waitPublicBatchProposeAnswer(t *testing.T, ctx context.Context, answer <-chan publicProposeAnswer) publicProposeAnswer {
	t.Helper()
	select {
	case got := <-answer:
		return got
	case <-ctx.Done():
		t.Fatalf("publicBatchPropose 没有返回：%v", ctx.Err())
		return publicProposeAnswer{}
	}
}

func assertPublicMessagePositions(t *testing.T, f publicRuntimeFixture, session auth.Session, wireTarget *apiv1.QueueTarget, messageIDs []string, wantOrdinals []uint32) {
	t.Helper()
	var commonIndex uint64
	for i, messageID := range messageIDs {
		response, err := f.runtime.publicAdminDataQuery(f.ctx, session, apiv1.Admin_LookupMessageIDs_FullMethodName,
			&apiv1.LookupMessageIDsRequest{Target: wireTarget, Consistency: apiv1.Consistency_CONSISTENCY_LINEARIZABLE, MessageId: messageID, Limit: 2})
		if err != nil {
			t.Fatalf("读取已接纳消息 %q 失败：%v", messageID, err)
		}
		page, ok := response.(*apiv1.LookupMessageIDsResponse)
		if !ok || page.GetOutcome() != apiv1.QueryOutcome_QUERY_OUTCOME_OK || len(page.GetItems()) != 1 {
			t.Fatalf("UNKNOWN 请求只能提交一次，messageID=%q page=%+v", messageID, response)
		}
		position := page.GetItems()[0].GetEntryId().GetPosition()
		if position == nil || position.GetIndex() == 0 || position.GetOrdinal() != wantOrdinals[i] {
			t.Fatalf("提交位置/批次 ordinal 不符合输入顺序，messageID=%q position=%+v", messageID, position)
		}
		if i == 0 {
			commonIndex = position.GetIndex()
		} else if position.GetIndex() != commonIndex {
			t.Fatalf("同一批次应共享 Raft index：first=%d current=%d", commonIndex, position.GetIndex())
		}
	}
}
