package client

import (
	"context"
	"errors"

	apiv1 "github.com/dong123444/RivetMQ/api/rivetmq/api/v1"
	"github.com/dong123444/RivetMQ/internal/apicontract"
)

// EnrollDataNodeInput声明数据节点，加入进度通过GetOperation查询。
type EnrollDataNodeInput struct {
	ActionID, Reason, NodeUID                   string
	ClientEndpoint, AdminEndpoint, RaftEndpoint string
	CertificateSAN                              string
	CertificateFingerprint                      [32]byte
	FaultDomain                                 string
}

// EnrollDataNode仅发送原登记动作；未知结果必须查询原Operation，不自动重放。
func (a *Admin) EnrollDataNode(ctx context.Context, input EnrollDataNodeInput) (AdminResult, error) {
	if a == nil || a.client == nil {
		return AdminResult{Outcome: OutcomeNotSent}, ErrInvalidArgument
	}
	request := &apiv1.EnrollDataNodeRequest{ClusterUid: a.client.config.ClusterUID, ActionId: input.ActionID, Reason: input.Reason, NodeUid: input.NodeUID, ClientEndpoint: input.ClientEndpoint, AdminEndpoint: input.AdminEndpoint, RaftEndpoint: input.RaftEndpoint, CertificateSan: input.CertificateSAN, CertificateFingerprint: append([]byte(nil), input.CertificateFingerprint[:]...), FaultDomain: input.FaultDomain}
	if err := apicontract.ValidateAdminRequest(request); err != nil {
		return AdminResult{Outcome: OutcomeNotSent}, ErrInvalidArgument
	}
	return a.write(ctx, input.ActionID, "", func(stub apiv1.AdminClient, callCtx context.Context) (*apiv1.AdminOperationResult, error) {
		response, err := stub.EnrollDataNode(callCtx, request)
		if err != nil || response == nil {
			return nil, err
		}
		result := response.GetResult()
		if result != nil && (result.GetCode() == apiv1.AdminOperationCode_ADMIN_OPERATION_CODE_APPLIED || result.GetCode() == apiv1.AdminOperationCode_ADMIN_OPERATION_CODE_ALREADY_APPLIED) && (result.GetNodeUid() != input.NodeUID || result.GetRevision() != 1) {
			return nil, errors.New("登记成功响应未绑定原节点和初始版本")
		}
		return response.GetResult(), nil
	})
}
