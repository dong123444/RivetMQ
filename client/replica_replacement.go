package client

import (
	"context"

	apiv1 "github.com/dong123444/RivetMQ/api/rivetmq/api/v1"
	"github.com/dong123444/RivetMQ/internal/apicontract"
)

type ReplicaReplacementInput struct {
	Target                                                    QueueTarget
	OwnerGroupUID                                             string
	ExpectedQueueRevision, ExpectedLifecycleEpoch             uint64
	OldNodeUID, TargetNodeUID                                 string
	OldReplicaID, TargetReplicaID, ExpectedTargetNodeRevision uint64
	AttemptID                                                 [16]byte
	ActionID, Reason                                          string
}

// BeginReplicaReplacement提交固定替换意图。使用 GetOperation 查询原动作和实际执行进度。
func (a *Admin) BeginReplicaReplacement(ctx context.Context, input ReplicaReplacementInput) (AdminResult, error) {
	if a == nil || a.client == nil || input.Target.ClusterUID != a.client.config.ClusterUID || input.AttemptID == ([16]byte{}) {
		return AdminResult{Outcome: OutcomeNotSent}, ErrInvalidArgument
	}
	req := &apiv1.BeginReplicaReplacementRequest{Target: targetProto(input.Target), OwnerGroupUid: input.OwnerGroupUID, ExpectedQueueRevision: input.ExpectedQueueRevision, ExpectedLifecycleEpoch: input.ExpectedLifecycleEpoch, OldNodeUid: input.OldNodeUID, OldReplicaId: input.OldReplicaID, TargetNodeUid: input.TargetNodeUID, TargetReplicaId: input.TargetReplicaID, ExpectedTargetNodeRevision: input.ExpectedTargetNodeRevision, AttemptId: input.AttemptID[:], ActionId: input.ActionID, Reason: input.Reason}
	if err := apicontract.ValidateAdminRequest(req); err != nil {
		return AdminResult{Outcome: OutcomeNotSent}, ErrInvalidArgument
	}
	return a.write(ctx, input.ActionID, "", func(stub apiv1.AdminClient, call context.Context) (*apiv1.AdminOperationResult, error) {
		resp, err := stub.BeginReplicaReplacement(call, req)
		return resp.GetResult(), err
	})
}
