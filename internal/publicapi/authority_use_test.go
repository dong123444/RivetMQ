package publicapi

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	apiv1 "github.com/dong123444/RivetMQ/api/rivetmq/api/v1"
	"github.com/dong123444/RivetMQ/internal/auth"
	"github.com/dong123444/RivetMQ/internal/meta"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

type useBackend struct {
	*testBackend
	uses []meta.AuthorityUse
	err  error
}

// 旧入口只用于行为RED，不能让未选择用途的认证冒充新合同。
func (b *useBackend) AuthenticateAPIKey(string) (auth.Session, error) {
	b.uses = append(b.uses, 0)
	return auth.Session{}, b.err
}

func (b *useBackend) AuthenticateAPIKeyForUse(_ string, use meta.AuthorityUse) (auth.Session, error) {
	b.uses = append(b.uses, use)
	return auth.Session{}, b.err
}

func (b *useBackend) AuthorizeMetrics(context.Context, auth.Session) error { return nil }

func TestPublicMethodsChooseAuthorityBeforeAuthentication(t *testing.T) {
	data := map[string]bool{}
	for _, name := range []string{"Publish", "PublishBatch", "Claim", "ACK", "NACK", "Renew", "AckBatch", "NackBatch", "RenewBatch", "GetDeliveryStatus"} {
		data["/rivetmq.api.v1.Client/"+name] = true
	}
	for _, name := range []string{"Redrive", "ForceRedrive", "Discard", "GetTask", "LookupMessageIDs", "ListTerminal", "ListAudit", "GetAdminAction"} {
		data["/rivetmq.api.v1.Admin/"+name] = true
	}
	count := 0
	for _, service := range []grpc.ServiceDesc{apiv1.Client_ServiceDesc, apiv1.Admin_ServiceDesc} {
		for _, method := range service.Methods {
			full := "/" + service.ServiceName + "/" + method.MethodName
			t.Run(full, func(t *testing.T) {
				backend := &useBackend{testBackend: &testBackend{}}
				// 客户端的用途声明没有权威性，只有服务端固定FullMethod决定用途。
				ctx := metadata.NewIncomingContext(context.Background(), metadata.Pairs("authorization", "Bearer test-key", "authority-use", "DATA", "x-rivetmq-authority-use", "MANAGEMENT"))
				called := false
				_, err := unaryInterceptor(backend, nil)(ctx, nil, &grpc.UnaryServerInfo{FullMethod: full}, func(ctx context.Context, _ any) (any, error) {
					_, ok := BackendSession(ctx)
					called = ok
					return nil, nil
				})
				want := meta.AuthorityManagement
				if data[full] {
					want = meta.AuthorityData
				}
				if err != nil || !called || len(backend.uses) != 1 || backend.uses[0] != want {
					t.Fatalf("未按固定方法选择认证用途: uses=%v want=%v called=%t err=%v", backend.uses, want, called, err)
				}
			})
			count++
		}
	}
	if count != 37 || len(data) != 18 {
		t.Fatalf("公开方法合同变化: total=%d data=%d", count, len(data))
	}
}

func TestUnknownPublicMethodNeverAuthenticates(t *testing.T) {
	backend := &useBackend{testBackend: &testBackend{}}
	ctx := metadata.NewIncomingContext(context.Background(), metadata.Pairs("authorization", "Bearer test-key"))
	called := false
	_, err := unaryInterceptor(backend, nil)(ctx, nil, &grpc.UnaryServerInfo{FullMethod: "/rivetmq.api.v1.Admin/Unknown"}, func(context.Context, any) (any, error) { called = true; return nil, nil })
	if status.Code(err) != codes.Unimplemented || called || len(backend.uses) != 0 {
		t.Fatalf("未知方法进入了认证或处理: uses=%v called=%t err=%v", backend.uses, called, err)
	}
}

func TestPublicAuthenticationPreservesAuthorityFailureClass(t *testing.T) {
	for _, test := range []struct {
		err  error
		code codes.Code
	}{
		{auth.ErrUnauthenticated, codes.Unauthenticated},
		{auth.ErrPermissionDenied, codes.PermissionDenied},
		{auth.ErrAuthorityUnavailable, codes.Unavailable},
		{auth.ErrServiceSealed, codes.Unavailable},
		{auth.ErrResourceLimit, codes.ResourceExhausted},
		{errors.New("unavailable internal proof"), codes.Unavailable},
	} {
		t.Run(test.code.String()+test.err.Error(), func(t *testing.T) {
			backend := &useBackend{testBackend: &testBackend{}, err: test.err}
			ctx := metadata.NewIncomingContext(context.Background(), metadata.Pairs("authorization", "Bearer test-key"))
			_, err := unaryInterceptor(backend, nil)(ctx, nil, &grpc.UnaryServerInfo{FullMethod: apiv1.Client_Publish_FullMethodName}, func(context.Context, any) (any, error) { t.Fatal("认证失败仍调用handler"); return nil, nil })
			if status.Code(err) != test.code {
				t.Fatalf("认证错误被误分类: got=%s want=%s", status.Code(err), test.code)
			}
		})
	}
}

func TestMetricsAlwaysAuthenticatesWithManagementAuthority(t *testing.T) {
	backend := &useBackend{testBackend: &testBackend{}}
	adm := newAdmission(testLimits())
	handler := httpHandler(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) }), adm, backend, nil)
	request := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	request.Header.Set("Authorization", "Bearer test-key")
	request.Header.Set("Authority-Use", "DATA")
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, request)
	if response.Code != http.StatusOK || len(backend.uses) != 1 || backend.uses[0] != meta.AuthorityManagement {
		t.Fatalf("metrics用途可被覆盖: status=%d uses=%v", response.Code, backend.uses)
	}
}
