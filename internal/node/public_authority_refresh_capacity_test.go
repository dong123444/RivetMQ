package node

import (
	"errors"
	"testing"

	apiv1 "github.com/dong123444/RivetMQ/api/rivetmq/api/v1"
	"github.com/dong123444/RivetMQ/internal/auth"
	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/metastore"
	"github.com/dong123444/RivetMQ/internal/queue"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// TestPublicPolicyRolloutReadReportsBusyAuthorityProof 验证已有 authority proof
// 占用时只读策略查询如实报告有限并发容量，不重发任何管理写入。
func TestPublicPolicyRolloutReadReportsBusyAuthorityProof(t *testing.T) {
	f := newPublicRuntimeFixture(t)
	target := createPublicTestQueue(t, f)
	queueUID := queue.QueueUID(target.GetQueueUid())
	actionID := meta.ActionID("capacity-policy-v2")

	// 只保留一个可用刷新槽，避免准备阶段的后台刷新并发占满 Gate 的单 pending proof。
	releases := make([]func(), 0, cap(f.runtime.refreshSlots))
	releaseAll := func() {
		for len(releases) > 0 {
			last := len(releases) - 1
			releases[last]()
			releases = releases[:last]
		}
	}
	for i := 0; i < cap(f.runtime.refreshSlots)-1; i++ {
		release, err := f.runtime.acquireRefreshSlot(f.ctx)
		if err != nil {
			releaseAll()
			t.Fatalf("占用准备阶段 authority refresh slot 失败: slot=%d err=%v", i, err)
		}
		releases = append(releases, release)
	}
	t.Cleanup(releaseAll)

	base := queue.DefaultTaskPolicy(2)
	definition, readErr := f.runtime.ReadMeta(f.ctx, metastore.Query{Kind: metastore.QueryQueueTopology, QueueUID: queueUID})
	if readErr != nil || !definition.Value.Found || definition.Value.Topology == nil {
		t.Fatalf("读取真实队列定义版本失败: found=%t err=%v", definition.Value.Found, readErr)
	}
	policy := &apiv1.TaskPolicy{PolicyVersion: base.PolicyVersion, MaxDeliveryAttempts: base.MaxDeliveryAttempts,
		LeaseDurationNanos: uint64(base.LeaseDuration), RetryAlgorithm: base.RetryAlgorithm,
		RetryBaseDelayNanos: uint64(base.RetryBaseDelay), RetryMultiplier: base.RetryMultiplier,
		RetryMaxDelayNanos: uint64(base.RetryMaxDelay), TerminalResultRetentionNanos: uint64(base.TerminalResultRetention),
		RedriveCooldownNanos: uint64(base.RedriveCooldown), MaxMessageBytes: base.MaxMessageBytes}
	message, err := f.runtime.AdminRPC(f.ctx, f.adminSession(t), apiv1.Admin_UpdateQueuePolicy_FullMethodName,
		&apiv1.UpdateQueuePolicyRequest{ClusterUid: string(f.options.ClusterUID), QueueUid: string(queueUID), ExpectedRevision: definition.Value.Topology.Definition.Revision,
			Policy: policy, ActionId: string(actionID), Reason: "验证有限 authority proof 并发"})
	if err != nil {
		t.Fatalf("唯一一次 UpdateQueuePolicy 调用失败: %v", err)
	}
	updated := message.(*apiv1.UpdateQueuePolicyResponse)
	if updated.GetResult().GetCode() != apiv1.AdminOperationCode_ADMIN_OPERATION_CODE_APPLIED || updated.GetRollout() == nil {
		t.Fatalf("策略写入未以单次 APPLIED 提交: code=%s rolloutPresent=%t", updated.GetResult().GetCode(), updated.GetRollout() != nil)
	}

	// 占住第四个槽后，背景服务不能再开始刷新；手工 pending proof 只代表一个已知队列。
	lastRelease, err := f.runtime.acquireRefreshSlot(f.ctx)
	if err != nil {
		t.Fatalf("占用最后一个 authority refresh slot 失败: %v", err)
	}
	releases = append(releases, lastRelease)
	if err := f.runtime.refreshAuthority(f.ctx); err != nil {
		t.Fatalf("持有全部刷新槽时刷新真实 authority proof 失败: %v", err)
	}
	session := f.adminSession(t)
	proofRequest, err := f.runtime.authGate.Load().BeginProof([]queue.QueueUID{queueUID})
	if err != nil {
		t.Fatalf("建立单资源 pending authority proof 失败: %v", err)
	}
	pending := true
	t.Cleanup(func() {
		if pending {
			_ = f.runtime.authGate.Load().CancelProof(proofRequest)
		}
	})

	// 保留三个槽，只放开一个让真实查询进入 refreshAuthority 并遇到已存在的 pending proof。
	releases[len(releases)-1]()
	releases = releases[:len(releases)-1]
	if _, err := f.runtime.ReadPolicyRolloutStatusAuthorized(f.ctx, session, queueUID, actionID, 32, nil); !errors.Is(err, auth.ErrResourceLimit) {
		t.Fatalf("pending proof 下只读授权查询应返回容量错误，got=%T", err)
	}
	_, rpcErr := f.runtime.AdminRPC(f.ctx, session, apiv1.Admin_GetPolicyRolloutStatus_FullMethodName,
		&apiv1.GetPolicyRolloutStatusRequest{ClusterUid: string(f.options.ClusterUID), QueueUid: string(queueUID), ActionId: string(actionID),
			Consistency: apiv1.Consistency_CONSISTENCY_LINEARIZABLE, Limit: 32})
	if status.Code(rpcErr) != codes.ResourceExhausted {
		t.Fatalf("pending proof 下 Admin RPC 应映射为 ResourceExhausted，got=%s", status.Code(rpcErr))
	}

	if err := f.runtime.authGate.Load().CancelProof(proofRequest); err != nil {
		t.Fatalf("清除测试 pending proof 失败: %v", err)
	}
	pending = false
	message, err = f.runtime.AdminRPC(f.ctx, session, apiv1.Admin_GetPolicyRolloutStatus_FullMethodName,
		&apiv1.GetPolicyRolloutStatusRequest{ClusterUid: string(f.options.ClusterUID), QueueUid: string(queueUID), ActionId: string(actionID),
			Consistency: apiv1.Consistency_CONSISTENCY_LINEARIZABLE, Limit: 32})
	if err != nil {
		t.Fatalf("pending proof 清除后同一只读查询应成功: %v", err)
	}
	rollout := message.(*apiv1.GetPolicyRolloutStatusResponse)
	if rollout.GetOutcome() != apiv1.QueryOutcome_QUERY_OUTCOME_OK || rollout.GetStatus() == nil || rollout.GetStatus().GetRevision() == 0 ||
		rollout.GetCommitPosition() == nil || rollout.GetCommitPosition().GetIndex() == 0 || rollout.GetDefinitionRevision() != updated.GetResult().GetRevision() {
		t.Fatalf("容量恢复后未返回已提交策略 rollout: outcome=%s statusPresent=%t commitPresent=%t definitionRevision=%d expected=%d",
			rollout.GetOutcome(), rollout.GetStatus() != nil, rollout.GetCommitPosition() != nil, rollout.GetDefinitionRevision(), updated.GetResult().GetRevision())
	}
}
