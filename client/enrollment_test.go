package client

import (
	"context"
	"errors"
	"testing"

	apiv1 "github.com/dong123444/RivetMQ/api/rivetmq/api/v1"
	"google.golang.org/grpc"
)

type enrollmentAdminStub struct {
	sdkAdminStub
	calls     int
	fail      bool
	wrongNode bool
}

func (s *enrollmentAdminStub) EnrollDataNode(_ context.Context, r *apiv1.EnrollDataNodeRequest, _ ...grpc.CallOption) (*apiv1.EnrollDataNodeResponse, error) {
	s.calls++
	if s.fail {
		return nil, errors.New("response lost")
	}
	result := verifiedAdminResult(r.GetClusterUid(), r.GetActionId(), apiv1.AdminOperationCode_ADMIN_OPERATION_CODE_APPLIED)
	result.NodeUid = r.GetNodeUid()
	if s.wrongNode {
		result.NodeUid = "other-node"
	}
	result.Revision = 1
	return &apiv1.EnrollDataNodeResponse{Result: result}, nil
}
func TestEnrollmentSDKPreservesUnknown(t *testing.T) {
	for _, fail := range []bool{false, true} {
		stub := &enrollmentAdminStub{fail: fail}
		c := adminTestClient(testConfig(), stub)
		input := EnrollDataNodeInput{ActionID: "enroll-d", Reason: "增加数据节点", NodeUID: "d", RaftEndpoint: "127.0.0.1:9002", CertificateSAN: "d", CertificateFingerprint: [32]byte{1}}
		result, err := c.Admin().EnrollDataNode(context.Background(), input)
		if stub.calls != 1 {
			t.Fatal("登记写入重复发送", stub.calls)
		}
		if fail {
			if err == nil || result.Outcome != OutcomeUnknown {
				t.Fatal(result, err)
			}
		} else if err != nil || result.Outcome != OutcomeKnownApplied || result.NodeUID != "d" {
			t.Fatal(result, err)
		}
		input.CertificateFingerprint = [32]byte{}
		result, err = c.Admin().EnrollDataNode(context.Background(), input)
		if err == nil || result.Outcome != OutcomeNotSent || stub.calls != 1 {
			t.Fatal("非法输入被发送", result, err)
		}
	}
}

func TestEnrollmentSDKRejectsMisdirectedSuccess(t *testing.T) {
	stub := &enrollmentAdminStub{wrongNode: true}
	c := adminTestClient(testConfig(), stub)
	result, err := c.Admin().EnrollDataNode(context.Background(), EnrollDataNodeInput{ActionID: "enroll-d", Reason: "增加数据节点", NodeUID: "d", RaftEndpoint: "127.0.0.1:9002", CertificateSAN: "d", CertificateFingerprint: [32]byte{1}})
	if err == nil || result.Outcome != OutcomeUnknown || stub.calls != 1 {
		t.Fatal("接受了其他节点成功或回放登记", result, err, stub.calls)
	}
}
