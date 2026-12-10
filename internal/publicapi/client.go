package publicapi

import (
	"context"

	apiv1 "github.com/dong123444/RivetMQ/api/rivetmq/api/v1"
)

type clientService struct {
	apiv1.UnimplementedClientServer
	Backend Backend
}

func (s *clientService) Publish(ctx context.Context, in *apiv1.PublishRequest) (*apiv1.PublishResponse, error) {
	out := new(apiv1.PublishResponse)
	if err := callBackend(ctx, s.Backend, false, "/rivetmq.api.v1.Client/Publish", in, out); err != nil {
		return nil, err
	}
	return out, nil
}
func (s *clientService) PublishBatch(ctx context.Context, in *apiv1.PublishBatchRequest) (*apiv1.PublishBatchResponse, error) {
	out := new(apiv1.PublishBatchResponse)
	if err := callBackend(ctx, s.Backend, false, "/rivetmq.api.v1.Client/PublishBatch", in, out); err != nil {
		return nil, err
	}
	return out, nil
}
func (s *clientService) Claim(ctx context.Context, in *apiv1.ClaimRequest) (*apiv1.ClaimResponse, error) {
	out := new(apiv1.ClaimResponse)
	if err := callBackend(ctx, s.Backend, false, "/rivetmq.api.v1.Client/Claim", in, out); err != nil {
		return nil, err
	}
	return out, nil
}
func (s *clientService) Renew(ctx context.Context, in *apiv1.RenewRequest) (*apiv1.RenewResponse, error) {
	out := new(apiv1.RenewResponse)
	if err := callBackend(ctx, s.Backend, false, "/rivetmq.api.v1.Client/Renew", in, out); err != nil {
		return nil, err
	}
	return out, nil
}
func (s *clientService) ACK(ctx context.Context, in *apiv1.ACKRequest) (*apiv1.ACKResponse, error) {
	out := new(apiv1.ACKResponse)
	if err := callBackend(ctx, s.Backend, false, "/rivetmq.api.v1.Client/ACK", in, out); err != nil {
		return nil, err
	}
	return out, nil
}
func (s *clientService) NACK(ctx context.Context, in *apiv1.NACKRequest) (*apiv1.NACKResponse, error) {
	out := new(apiv1.NACKResponse)
	if err := callBackend(ctx, s.Backend, false, "/rivetmq.api.v1.Client/NACK", in, out); err != nil {
		return nil, err
	}
	return out, nil
}
func (s *clientService) AckBatch(ctx context.Context, in *apiv1.ACKBatchRequest) (*apiv1.ACKBatchResponse, error) {
	out := new(apiv1.ACKBatchResponse)
	if err := callBackend(ctx, s.Backend, false, "/rivetmq.api.v1.Client/AckBatch", in, out); err != nil {
		return nil, err
	}
	return out, nil
}
func (s *clientService) RenewBatch(ctx context.Context, in *apiv1.RenewBatchRequest) (*apiv1.RenewBatchResponse, error) {
	out := new(apiv1.RenewBatchResponse)
	if err := callBackend(ctx, s.Backend, false, "/rivetmq.api.v1.Client/RenewBatch", in, out); err != nil {
		return nil, err
	}
	return out, nil
}
func (s *clientService) NackBatch(ctx context.Context, in *apiv1.NACKBatchRequest) (*apiv1.NACKBatchResponse, error) {
	out := new(apiv1.NACKBatchResponse)
	if err := callBackend(ctx, s.Backend, false, "/rivetmq.api.v1.Client/NackBatch", in, out); err != nil {
		return nil, err
	}
	return out, nil
}
func (s *clientService) GetDeliveryStatus(ctx context.Context, in *apiv1.GetDeliveryStatusRequest) (*apiv1.GetDeliveryStatusResponse, error) {
	out := new(apiv1.GetDeliveryStatusResponse)
	if err := callBackend(ctx, s.Backend, false, "/rivetmq.api.v1.Client/GetDeliveryStatus", in, out); err != nil {
		return nil, err
	}
	return out, nil
}

var _ apiv1.ClientServer = (*clientService)(nil)
