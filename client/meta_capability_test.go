package client

import (
	"context"
	"errors"
	"testing"

	apiv1 "github.com/dong123444/RivetMQ/api/rivetmq/api/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestMetaFormatSupportSDK(t *testing.T) {
	t.Run("枚举文本", func(t *testing.T) {
		for _, test := range []struct {
			value MetaFormatProbeState
			want  string
		}{
			{MetaFormatProbeStateUnspecified, "UNSPECIFIED"},
			{MetaFormatProbeStateReported, "REPORTED"},
			{MetaFormatProbeStateUnknown, "UNKNOWN"},
			{MetaFormatProbeState(99), "UNKNOWN(99)"},
		} {
			if got := test.value.String(); got != test.want {
				t.Errorf("state %d.String()=%q，期望 %q", test.value, got, test.want)
			}
		}
		for _, test := range []struct {
			value MetaFormatProbeReason
			want  string
		}{
			{MetaFormatProbeReasonNone, "NONE"},
			{MetaFormatProbeReasonTimeout, "TIMEOUT"},
			{MetaFormatProbeReasonUnreachable, "UNREACHABLE"},
			{MetaFormatProbeReasonEndpointUnavailable, "ENDPOINT_UNAVAILABLE"},
			{MetaFormatProbeReasonInvalidResponse, "INVALID_RESPONSE"},
			{MetaFormatProbeReason(99), "UNKNOWN(99)"},
		} {
			if got := test.value.String(); got != test.want {
				t.Errorf("reason %d.String()=%q，期望 %q", test.value, got, test.want)
			}
		}
	})

	t.Run("输入与不触发线性发现", func(t *testing.T) {
		stub := &metaFormatSDKStub{}
		admin := operationAdmin(t, &operationSDKStub{}, 1)
		admin.client.adminStub = stub
		if _, err := admin.GetMetaFormatSupport(nil); !errors.Is(err, ErrInvalidArgument) {
			t.Fatalf("nil context 应在网络前拒绝，得到 %v", err)
		}
		if stub.calls != 0 || stub.describeCalls != 0 {
			t.Fatalf("无效输入触发了 RPC: calls=%d describe=%d", stub.calls, stub.describeCalls)
		}

		stub.response = metaFormatResponse()
		got, err := admin.GetMetaFormatSupport(context.Background())
		if err != nil {
			t.Fatalf("GetMetaFormatSupport: %v", err)
		}
		if got.ClusterUID != "cluster-a" || got.MetaGroupUID != "meta-a" || got.Observation.SourceNodeUID != "node-a" || got.ObservedAt != "2026-10-30T09:00:00.123456789Z" {
			t.Fatalf("响应作用域或来源映射错误: %+v", got)
		}
		if got.Observation.Consistency != ConsistencyEventual || got.Observation.ReadIndex != 0 || !got.Partial || len(got.Voters) != 3 {
			t.Fatalf("观察类型或部分状态错误: %+v", got)
		}
		if got.Voters[0].NodeUID != "node-a" || got.Voters[0].ReplicaID != 1 || got.Voters[0].State != MetaFormatProbeStateReported || got.Voters[0].Reason != MetaFormatProbeReasonNone {
			t.Fatalf("REPORTED voter 映射错误: %+v", got.Voters[0])
		}
		if got.Voters[1].NodeUID != "node-b" || got.Voters[1].State != MetaFormatProbeStateUnknown || got.Voters[1].Reason != MetaFormatProbeReasonEndpointUnavailable || len(got.Voters[1].DecodableMetaFrameVersions) != 0 {
			t.Fatalf("UNKNOWN voter 映射错误: %+v", got.Voters[1])
		}
		stub.response.Voters[0].DecodableMetaFrameVersions[0] = 88
		if got.Voters[0].DecodableMetaFrameVersions[0] != 1 {
			t.Fatalf("wire 响应切片与 SDK 返回值共享底层数组: %v", got.Voters[0].DecodableMetaFrameVersions)
		}
		got.Voters[0].DecodableMetaFrameVersions[1] = 99
		if stub.response.Voters[0].DecodableMetaFrameVersions[1] != 2 {
			t.Fatalf("SDK 返回值的版本切片未独立复制: %v", got.Voters[0].DecodableMetaFrameVersions)
		}
		if stub.calls != 1 || stub.describeCalls != 0 {
			t.Fatalf("方法不应做线性路由发现: calls=%d describe=%d", stub.calls, stub.describeCalls)
		}
	})

	t.Run("拒绝不一致响应为 OutcomeUnknown", func(t *testing.T) {
		cases := map[string]func(*apiv1.GetMetaFormatSupportResponse){
			"错误 cluster scope":     func(r *apiv1.GetMetaFormatSupportResponse) { r.ClusterUid = "other-cluster" },
			"缺少 group scope":       func(r *apiv1.GetMetaFormatSupportResponse) { r.MetaGroupUid = "" },
			"来源不在 reported voter":  func(r *apiv1.GetMetaFormatSupportResponse) { r.Observation.SourceNodeUid = "node-b" },
			"错误 observation group": func(r *apiv1.GetMetaFormatSupportResponse) { r.Observation.MetaGroupUid = "other-meta" },
			"错误 consistency": func(r *apiv1.GetMetaFormatSupportResponse) {
				r.Observation.Consistency = apiv1.Consistency_CONSISTENCY_LINEARIZABLE
			},
			"非零 read index": func(r *apiv1.GetMetaFormatSupportResponse) { r.Observation.ReadIndex = 1 },
			"未知 state":      func(r *apiv1.GetMetaFormatSupportResponse) { r.Voters[0].State = apiv1.MetaFormatProbeState(99) },
			"未知 reason":     func(r *apiv1.GetMetaFormatSupportResponse) { r.Voters[0].Reason = apiv1.MetaFormatProbeReason(99) },
			"REPORTED 含零版本": func(r *apiv1.GetMetaFormatSupportResponse) { r.Voters[0].DecodableMetaFrameVersions = []uint32{0, 2} },
			"REPORTED 版本乱序": func(r *apiv1.GetMetaFormatSupportResponse) {
				r.Voters[0].DecodableMetaFrameVersions = []uint32{1, 3, 2}
			},
			"REPORTED 版本超出 uint16": func(r *apiv1.GetMetaFormatSupportResponse) {
				r.Voters[0].DecodableMetaFrameVersions = []uint32{1, 65536}
			},
			"UNKNOWN 带版本":       func(r *apiv1.GetMetaFormatSupportResponse) { r.Voters[1].DecodableMetaFrameVersions = []uint32{1} },
			"partial 不匹配":       func(r *apiv1.GetMetaFormatSupportResponse) { r.Partial = false },
			"duplicate replica": func(r *apiv1.GetMetaFormatSupportResponse) { r.Voters[1].ReplicaId = 1 },
		}
		for name, mutate := range cases {
			t.Run(name, func(t *testing.T) {
				stub := &metaFormatSDKStub{response: metaFormatResponse()}
				mutate(stub.response)
				admin := operationAdmin(t, &operationSDKStub{}, 1)
				admin.client.adminStub = stub
				got, err := admin.GetMetaFormatSupport(context.Background())
				var unknown *OutcomeError
				if !errors.As(err, &unknown) || unknown.Outcome != OutcomeUnknown || len(got.Voters) != 0 {
					t.Fatalf("无效响应未保守映射为 OutcomeUnknown: got=%+v err=%v", got, err)
				}
			})
		}
	})

	t.Run("旧 seed 失败后只读重试其他 seed", func(t *testing.T) {
		stub := &metaFormatSDKStub{response: metaFormatResponse(), failures: []error{status.Error(codes.Unimplemented, "method not found")}}
		admin := operationAdmin(t, &operationSDKStub{}, 2)
		// 两个 seed 使用同一个测试 stub，第一次模拟旧程序不识别 RPC，第二次返回新程序结果。
		admin.client.adminStub = stub
		got, err := admin.GetMetaFormatSupport(context.Background())
		if err != nil || got.ClusterUID != "cluster-a" || stub.calls != 2 {
			t.Fatalf("SDK 未沿 seed 进行同一只读 RPC 重试: result=%+v calls=%d err=%v", got, stub.calls, err)
		}
		if stub.requests[0].GetClusterUid() != "cluster-a" || stub.requests[1].GetClusterUid() != "cluster-a" || stub.describeCalls != 0 {
			t.Fatalf("重试改变请求作用域或触发发现: requests=%v describe=%d", stub.requests, stub.describeCalls)
		}
	})

	t.Run("全部 seed 失败保持 OutcomeUnknown", func(t *testing.T) {
		stub := &metaFormatSDKStub{failures: []error{status.Error(codes.Unimplemented, "method not found"), errors.New("response lost")}}
		admin := operationAdmin(t, &operationSDKStub{}, 2)
		admin.client.adminStub = stub
		got, err := admin.GetMetaFormatSupport(context.Background())
		var unknown *OutcomeError
		if !errors.As(err, &unknown) || unknown.Outcome != OutcomeUnknown || len(got.Voters) != 0 || stub.calls != 2 {
			t.Fatalf("所有 seed 失败时必须保留 OutcomeUnknown: result=%+v calls=%d err=%v", got, stub.calls, err)
		}
	})
}

type metaFormatSDKStub struct {
	apiv1.AdminClient
	response      *apiv1.GetMetaFormatSupportResponse
	failures      []error
	requests      []*apiv1.GetMetaFormatSupportRequest
	calls         int
	describeCalls int
}

func (s *metaFormatSDKStub) GetMetaFormatSupport(_ context.Context, request *apiv1.GetMetaFormatSupportRequest, _ ...grpc.CallOption) (*apiv1.GetMetaFormatSupportResponse, error) {
	s.calls++
	s.requests = append(s.requests, request)
	if i := s.calls - 1; i < len(s.failures) && s.failures[i] != nil {
		return nil, s.failures[i]
	}
	return s.response, nil
}

func (s *metaFormatSDKStub) DescribeCluster(context.Context, *apiv1.DescribeClusterRequest, ...grpc.CallOption) (*apiv1.DescribeClusterResponse, error) {
	s.describeCalls++
	return nil, errors.New("unexpected linear route discovery")
}

func metaFormatResponse() *apiv1.GetMetaFormatSupportResponse {
	return &apiv1.GetMetaFormatSupportResponse{
		ClusterUid: "cluster-a", MetaGroupUid: "meta-a", ObservedAt: "2026-10-30T09:00:00.123456789Z", Partial: true,
		Observation: &apiv1.Observation{SourceNodeUid: "node-a", MetaGroupUid: "meta-a", Consistency: apiv1.Consistency_CONSISTENCY_EVENTUAL},
		Voters: []*apiv1.MetaVoterFormatSupport{
			{NodeUid: "node-a", ReplicaId: 1, State: apiv1.MetaFormatProbeState_META_FORMAT_PROBE_STATE_REPORTED, Reason: apiv1.MetaFormatProbeReason_META_FORMAT_PROBE_REASON_NONE, DecodableMetaFrameVersions: []uint32{1, 2, 3, 4, 5, 6}},
			{NodeUid: "node-b", ReplicaId: 2, State: apiv1.MetaFormatProbeState_META_FORMAT_PROBE_STATE_UNKNOWN, Reason: apiv1.MetaFormatProbeReason_META_FORMAT_PROBE_REASON_ENDPOINT_UNAVAILABLE},
			{NodeUid: "node-c", ReplicaId: 3, State: apiv1.MetaFormatProbeState_META_FORMAT_PROBE_STATE_REPORTED, Reason: apiv1.MetaFormatProbeReason_META_FORMAT_PROBE_REASON_NONE, DecodableMetaFrameVersions: []uint32{1, 2, 3, 4, 5, 6}},
		},
	}
}
