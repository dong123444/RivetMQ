package publicapi

import (
	"context"
	"testing"

	apiv1 "github.com/dong123444/RivetMQ/api/rivetmq/api/v1"
	"github.com/dong123444/RivetMQ/internal/auth"
	"github.com/dong123444/RivetMQ/internal/meta"
	"google.golang.org/protobuf/proto"
)

type metaCapabilityBackend struct {
	method  string
	request proto.Message
}

func (b *metaCapabilityBackend) AuthenticateAPIKeyForUse(string, meta.AuthorityUse) (auth.Session, error) {
	return auth.Session{}, nil
}
func (b *metaCapabilityBackend) ClientRPC(context.Context, auth.Session, string, proto.Message) (proto.Message, error) {
	return nil, nil
}
func (b *metaCapabilityBackend) AdminRPC(_ context.Context, _ auth.Session, method string, request proto.Message) (proto.Message, error) {
	b.method, b.request = method, request
	return &apiv1.GetMetaFormatSupportResponse{ClusterUid: "cluster-a"}, nil
}

func TestMetaFormatSupportP3(t *testing.T) {
	const method = apiv1.Admin_GetMetaFormatSupport_FullMethodName
	class, ok := classifyMethod(method)
	if !ok || class != priorityP3 {
		t.Fatalf("GetMetaFormatSupport priority=%v ok=%t，期望 P3", class, ok)
	}
	name, ok := operationSpanName(method)
	if !ok || name != "get_meta_format_support" {
		t.Fatalf("GetMetaFormatSupport span=%q ok=%t，期望固定名 get_meta_format_support", name, ok)
	}
	backend := &metaCapabilityBackend{}
	request := &apiv1.GetMetaFormatSupportRequest{ClusterUid: "cluster-a"}
	service := &adminService{Backend: backend}
	ctx := context.WithValue(context.Background(), sessionContextKey, auth.Session{})
	response, err := service.GetMetaFormatSupport(ctx, request)
	if err != nil {
		t.Fatalf("GetMetaFormatSupport 转发失败：%v", err)
	}
	if backend.method != method || backend.request != request {
		t.Fatalf("backend 收到 method=%q request=%T (%p)，期望 method=%q 原 request=%p", backend.method, backend.request, backend.request, method, request)
	}
	if response.GetClusterUid() != "cluster-a" {
		t.Fatalf("响应未从 typed backend 转发：%+v", response)
	}
}
