package raftplane

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"

	"go.etcd.io/raft/v3/raftpb"
)

type scopedDataHandler struct {
	*testNetworkHandler
	scope GroupScope
}

func (h *scopedDataHandler) ValidatePeer(_ context.Context, peer string, header Header) error {
	if peer != "a" || header.Scope != h.scope || header.From != 1 || header.To != 2 {
		return context.Canceled
	}
	return nil
}

func TestDynamicDataPeerRequiresExactScopeAndCurrentBinding(t *testing.T) {
	pair := testPair(t, "127.0.0.1:1")
	scope := GroupScope{Kind: "DATA", ClusterUID: "cluster", QueueUID: "q", PartitionUID: "p", OwnerGroupUID: "g"}
	a, b := pair.server.Peers[0], pair.client.Peers[1]
	// 双方均不在对方固定清单中，目录引导也不参与此次通信。
	pair.server.Peers = pair.server.Peers[1:]
	pair.client.Peers = pair.client.Peers[:1]
	var serverRevoked, clientRevoked, wrongPin atomic.Bool
	var handshakes atomic.Int32
	pair.server.ResolveDataHandshakePeer = func(node string) (Peer, error) {
		handshakes.Add(1)
		if node != "a" || serverRevoked.Load() {
			return Peer{}, context.Canceled
		}
		return a, nil
	}
	pair.server.ResolveDataPeer = func(s GroupScope, node string) (Peer, error) {
		if s != scope || node != "a" || serverRevoked.Load() {
			return Peer{}, context.Canceled
		}
		return a, nil
	}
	pair.client.ResolveDataPeer = func(s GroupScope, node string) (Peer, error) {
		if s != scope || node != "b" || clientRevoked.Load() {
			return Peer{}, context.Canceled
		}
		p := b
		if wrongPin.Load() {
			p.Fingerprint[0]++
		}
		return p, nil
	}
	handler := &scopedDataHandler{testNetworkHandler: &testNetworkHandler{}, scope: scope}
	server, err := Listen(pair.server, Limits{}, "127.0.0.1:0", handler)
	if err != nil {
		t.Fatal(err)
	}
	defer server.Close(context.Background())
	b.Endpoint = server.Addr().String()
	client, err := NewClient(pair.client, Limits{})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close(context.Background())
	header := networkHeader()
	header.Scope = scope
	m := raftpb.Message{Type: raftpb.MsgHeartbeat, From: 1, To: 2, Term: 3}
	if err := client.Send(context.Background(), header, m); err != nil {
		t.Fatal("实际双向动态TLS DATA通信被固定清单阻断", err)
	}
	if err := client.Send(context.Background(), header, m); err != nil {
		t.Fatal(err)
	}
	if handshakes.Load() != 1 {
		t.Fatal("同一当前绑定没有复用TLS连接", handshakes.Load())
	}
	serverRevoked.Store(true)
	if err := client.Send(context.Background(), header, m); err == nil {
		t.Fatal("已复用连接绕过接收端当前成员检查")
	}
	if handshakes.Load() != 1 {
		t.Fatal("撤销反例未使用原TLS连接")
	}
	serverRevoked.Store(false)
	foreign := header
	foreign.Scope.PartitionUID = "foreign"
	if err := client.Send(context.Background(), foreign, m); err == nil {
		t.Fatal("动态身份跨分区发送")
	}
	// 绕过本机发送解析器，直接检验接收端的scope与证书绑定。
	payload, _ := m.Marshal()
	client.identity.ResolveDataPeer = func(GroupScope, string) (Peer, error) { return b, nil }
	resp, err := client.request(context.Background(), foreign, recordMessage, payload)
	if err == nil {
		if resp.StatusCode < 400 {
			t.Error("接收端接受了其他scope")
		}
		resp.Body.Close()
	}
	client.identity.ResolveDataPeer = pair.client.ResolveDataPeer
	wrongPin.Store(true)
	if err := client.Send(context.Background(), header, m); err == nil {
		t.Fatal("错误pin获得DATA通信")
	}
	wrongPin.Store(false)
	clientRevoked.Store(true)
	if err := client.Send(context.Background(), header, m); err == nil {
		t.Fatal("本机已撤销成员仍可发送")
	}
	clientRevoked.Store(false)
	serverRevoked.Store(true)
	if err := client.Send(context.Background(), header, m); err == nil {
		t.Fatal("接收端已撤销成员仍可发送")
	}
	serverRevoked.Store(false)
	if _, err := client.Control(context.Background(), networkHeader(), ControlRequest{Kind: ControlInitProbe, Nonce: header.Nonce}); err == nil {
		t.Fatal("动态DATA身份获得Meta控制权限")
	}
	handler.mu.Lock()
	count := len(handler.steps)
	controls := handler.controls
	handler.mu.Unlock()
	if count != 2 || controls != 0 {
		t.Fatalf("未授权请求到达处理器: steps=%d controls=%d", count, controls)
	}
}

func TestDynamicDataClientCacheIsBoundedAndDoesNotEvictActiveResponses(t *testing.T) {
	pair := testPair(t, "127.0.0.1:1")
	client, err := NewClient(pair.client, Limits{})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close(context.Background())
	peer := func(i int) Peer {
		return Peer{NodeUID: fmt.Sprintf("dynamic-%d", i), Endpoint: "127.0.0.1:1", SAN: "127.0.0.1", Fingerprint: [32]byte{1}}
	}
	releases := make([]func(), maxDataPeerClients)
	for i := range releases {
		_, releases[i], err = client.leaseDataClient(peer(i))
		if err != nil {
			t.Fatal(err)
		}
	}
	if _, _, err := client.leaseDataClient(peer(maxDataPeerClients)); err == nil {
		t.Fatal("缓存逐出了有在途响应的client")
	}
	releases[0]()
	_, release, err := client.leaseDataClient(peer(maxDataPeerClients))
	if err != nil {
		t.Fatal("无法逐出已排空的最旧client", err)
	}
	release()
	if len(client.dataClients) != maxDataPeerClients || client.dataClients[peer(0).NodeUID] != nil {
		t.Fatal("动态缓存无界增长或错误逐出")
	}
	changed := peer(1)
	changed.Fingerprint[0]++
	if _, _, err := client.leaseDataClient(changed); err == nil {
		t.Fatal("在途原绑定被替换")
	}
	for _, release := range releases[1:] {
		release()
	}
	_, release, err = client.leaseDataClient(changed)
	if err != nil {
		t.Fatal("排空后未允许新绑定", err)
	}
	release()
}
