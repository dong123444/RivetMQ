package apicontract

import (
	"errors"
	"strings"
	"testing"

	apiv1 "github.com/dong123444/RivetMQ/api/rivetmq/api/v1"
	"google.golang.org/protobuf/proto"
)

func TestValidateAdminRequestEnforcesKnownTypedRequests(t *testing.T) {
	valid := &apiv1.CreateCredentialRequest{ClusterUid: "cluster", KeyId: "0123456789abcdef0123456789abcdef", Principal: "operator", Roles: []string{"reader"}, ActionId: "create-credential", Reason: "approved change"}
	if err := ValidateAdminRequest(valid); err != nil {
		t.Fatalf("valid credential request rejected: %v", err)
	}
	if err := ValidateAdminRequest(&apiv1.PublishBatchRequest{}); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("Client RPC type must not be accepted by Admin validator: %v", err)
	}
}

func TestValidateAdminRequestRejectsUnknownFieldsAtEveryDepth(t *testing.T) {
	tests := []struct {
		name string
		wire proto.Message
	}{
		{name: "request", wire: &apiv1.CreateCredentialRequest{ClusterUid: "cluster", KeyId: "0123456789abcdef0123456789abcdef", Principal: "operator", Roles: []string{"reader"}, ActionId: "create", Reason: "test"}},
		{name: "nested grant", wire: &apiv1.UpsertRoleRequest{ClusterUid: "cluster", RoleId: "reader", Grants: []*apiv1.RoleGrant{{Permission: apiv1.AdminPermission_ADMIN_PERMISSION_QUEUE_INSPECT, ResourceKind: apiv1.AdminResourceKind_ADMIN_RESOURCE_KIND_QUEUE, ResourceUid: "queue"}}, ActionId: "upsert", Reason: "test"}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			unknown := []byte{0xa0, 0x06, 0x01}
			test.wire.ProtoReflect().SetUnknown(unknown)
			if err := ValidateAdminRequest(test.wire); !errors.Is(err, ErrProtocol) {
				t.Fatalf("unknown protobuf fields must be rejected: %v", err)
			}
		})
	}
	grantRequest := &apiv1.UpsertRoleRequest{ClusterUid: "cluster", RoleId: "reader", Grants: []*apiv1.RoleGrant{{Permission: apiv1.AdminPermission_ADMIN_PERMISSION_QUEUE_INSPECT, ResourceKind: apiv1.AdminResourceKind_ADMIN_RESOURCE_KIND_QUEUE, ResourceUid: "queue"}}, ActionId: "upsert", Reason: "test"}
	grantRequest.Grants[0].ProtoReflect().SetUnknown([]byte{0xa0, 0x06, 0x01})
	if err := ValidateAdminRequest(grantRequest); !errors.Is(err, ErrProtocol) {
		t.Fatalf("nested unknown fields must be rejected: %v", err)
	}
}

func TestValidateAdminRequestBoundsBytesAndAuditReason(t *testing.T) {
	base := &apiv1.CreateCredentialRequest{ClusterUid: "cluster", KeyId: "0123456789abcdef0123456789abcdef", Principal: "operator", Roles: []string{"reader"}, ActionId: "create", Reason: strings.Repeat("r", MaxAdminRequestBytes)}
	if err := ValidateAdminRequest(base); !errors.Is(err, ErrBudgetExceeded) {
		t.Fatalf("oversized request must fail the public request budget: %v", err)
	}
	base.Reason = "invalid\nreason"
	if err := ValidateAdminRequest(base); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("control characters in audit reason must be rejected: %v", err)
	}
}

func TestValidateAdminCredentialAndRoleRequestsUseTypedIdentity(t *testing.T) {
	credential := &apiv1.CreateCredentialRequest{ClusterUid: "cluster", KeyId: "not-a-fixed-32-hex-id", Principal: "operator", Roles: []string{"reader"}, ActionId: "create", Reason: "test"}
	if err := ValidateAdminRequest(credential); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("credential key ID must be fixed canonical identity: %v", err)
	}
	credential.KeyId = "0123456789abcdef0123456789abcdef"
	credential.Roles = []string{"reader", "reader"}
	if err := ValidateAdminRequest(credential); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("credential roles must not duplicate: %v", err)
	}
	role := &apiv1.UpsertRoleRequest{ClusterUid: "cluster", RoleId: "reader", Grants: []*apiv1.RoleGrant{{Permission: apiv1.AdminPermission_ADMIN_PERMISSION_QUEUE_INSPECT, ResourceKind: apiv1.AdminResourceKind_ADMIN_RESOURCE_KIND_UNSPECIFIED, ResourceUid: "queue"}}, ActionId: "upsert", Reason: "test"}
	if err := ValidateAdminRequest(role); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("RoleGrant must carry typed resource kind: %v", err)
	}
	role.Grants[0].ResourceKind = apiv1.AdminResourceKind_ADMIN_RESOURCE_KIND_QUEUE
	role.Grants[0].ResourceUid = ""
	if err := ValidateAdminRequest(role); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("queue permission must bind an explicit QueueUID: %v", err)
	}
}
