package raftplane

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/dong123444/RivetMQ/internal/meta"
)

type testReplicaHandler struct {
	*testNetworkHandler
	calls atomic.Int32
}

func (h *testReplicaHandler) HandleReplicaControl(_ context.Context, peer Peer, r ReplicaControlRequest) (ReplicaControlResponse, error) {
	h.calls.Add(1)
	if peer.NodeUID != string(r.Coordinator.Instance.NodeUID) {
		return ReplicaControlResponse{}, context.Canceled
	}
	return ReplicaControlResponse{Request: r, BootID: [16]byte{9}}, nil
}

func TestReplicaControlDynamicTargetRequiresFixedCallerAndExactReply(t *testing.T) {
	for _, dynamicCaller := range []bool{false, true} {
		t.Run(map[bool]string{false: "fixed coordinator", true: "dynamic caller denied"}[dynamicCaller], func(t *testing.T) {
			pair := testPair(t, "127.0.0.1:1")
			fixture, _ := serviceLifecycleTargetFixture(t, meta.ServiceTargetProbeKind)
			request := ReplicaControlRequest{Coordinator: fixture.Control.Coordinator, ToNodeUID: "b", MetaBootstrapDigest: fixture.Bootstrap.MetaBootstrapDigest, Nonce: [16]byte{1}, Kind: ControlEnsureReplica, Scope: GroupScope{Kind: "DATA", ClusterUID: "cluster", QueueUID: "q", PartitionUID: "p", OwnerGroupUID: "g"}, AttemptID: meta.AttemptID{2}, ReplicaID: 22, PlacementEpoch: 1}
			pair.client.MetaBootstrapDigest, pair.server.MetaBootstrapDigest = request.MetaBootstrapDigest, request.MetaBootstrapDigest
			caller, target := pair.server.Peers[0], pair.client.Peers[1]
			pair.client.Peers = pair.client.Peers[:1]
			if dynamicCaller {
				pair.server.Peers = pair.server.Peers[1:]
				pair.server.ResolveBootstrapPeer = func(context.Context, string) (Peer, error) { return caller, nil }
			}
			h := &testReplicaHandler{testNetworkHandler: &testNetworkHandler{}}
			server, err := Listen(pair.server, Limits{}, "127.0.0.1:0", h)
			if err != nil {
				t.Fatal(err)
			}
			defer server.Close(context.Background())
			target.Endpoint = server.Addr().String()
			client, err := NewClient(pair.client, Limits{})
			if err != nil {
				t.Fatal(err)
			}
			defer client.Close(context.Background())
			response, err := client.ReplicaControl(context.Background(), target, request)
			if dynamicCaller {
				if err == nil || h.calls.Load() != 0 {
					t.Fatal("动态握手候选获得创建控制", err)
				}
				return
			}
			if err != nil || h.calls.Load() != 1 {
				t.Fatal("固定协调者未能访问动态DATA目标", err)
			}
			response.Request.Nonce[0]++
			if request.ValidateResponse(response) == nil {
				t.Fatal("不同原请求的回复被接受")
			}
			wrong := target
			wrong.Fingerprint[0]++
			if _, err := client.ReplicaControl(context.Background(), wrong, request); err == nil {
				t.Fatal("动态目标错pin仍成功")
			}
			if h.calls.Load() != 1 {
				t.Fatal("错pin请求或自动重放到达处理器")
			}
			for _, path := range []string{replicaControlPath + "?", replicaControlPath + "?x=1", replicaControlPath + "/", "/node/%64ata-replica/v1"} {
				w := httptest.NewRecorder()
				server.serveReplicaControl(w, httptest.NewRequest(http.MethodPost, path, nil))
				if w.Code != http.StatusNotFound {
					t.Fatal("错误路径未拒绝", path, w.Code)
				}
			}
		})
	}
}

func TestLifecycleTargetUsesZeroMetaReceiverWithoutInventingDataMetaID(t *testing.T) {
	r, response := serviceLifecycleTargetFixture(t, meta.ServiceTargetProbeKind)
	r.Bootstrap.ControllerReplicaID = 0
	response.Bootstrap = r.Bootstrap
	if err := r.Validate(); err != nil {
		t.Fatal("纯DATA目标不能表示无Meta接收副本", err)
	}
	if err := r.ValidateResponse(response); err != nil {
		t.Fatal(err)
	}
	own := serviceLifecycleGrantFixture(t)
	own.Bootstrap.ControllerReplicaID = 0
	if own.Validate() == nil {
		t.Fatal("自身授权请求借目标控制规则逃到非controller")
	}
}
