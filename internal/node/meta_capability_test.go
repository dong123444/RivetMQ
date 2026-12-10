package node

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"sync"
	"testing"
	"time"

	apiv1 "github.com/dong123444/RivetMQ/api/rivetmq/api/v1"
	"github.com/dong123444/RivetMQ/internal/auth"
	"github.com/dong123444/RivetMQ/internal/metaraft"
	"github.com/dong123444/RivetMQ/internal/metastore"
	"github.com/dong123444/RivetMQ/internal/raftplane"
	"go.etcd.io/raft/v3/raftpb"
)

func TestMetaCapabilityAggregation(t *testing.T) {
	t.Run("RF1 本机来源为 EVENTUAL", func(t *testing.T) {
		options := testNodeOptions(t)
		address := freeProcessLoopbackAddress(t)
		options.ListenAddress = address
		options.Peers[0].Endpoint = address
		options.DataDir = shortNodeRoot(t)
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		runtime, err := Open(ctx, options)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			closeCtx, closeCancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer closeCancel()
			if err := runtime.Close(closeCtx); err != nil {
				t.Errorf("关闭 RF1 Runtime: %v", err)
			}
		})
		waitBatchMetaLeader(t, ctx, runtime)

		response, err := runtime.observeMetaFormatSupport(ctx)
		if err != nil {
			t.Fatalf("RF1 本机 Meta 能力聚合: %v", err)
		}
		assertMetaCapabilityResponse(t, response, string(options.ClusterUID), string(options.MetaGroupUID), string(options.NodeUID), []uint64{1})

		request := raftplane.MetaCapabilityRequest{ProtocolVersion: 1, ClusterUID: string(options.ClusterUID), MetaGroupUID: string(options.MetaGroupUID),
			FromNodeUID: "unconfigured-peer", ToNodeUID: string(options.NodeUID), FromReplicaID: 2, ToReplicaID: 1,
			FromBootID: [16]byte{1}, FromRunID: [16]byte{1}, FromEpoch: 1, Nonce: [16]byte{1}}
		if _, err := runtime.HandleMetaCapability(ctx, request.FromNodeUID, request); err == nil || errors.Is(err, metaraft.ErrClosed) {
			t.Fatalf("活动 Runtime 应由固定 voter 配对拒绝未知对端，而非报告已关闭: %v", err)
		}
		closeCtx, closeCancel := context.WithTimeout(context.Background(), 10*time.Second)
		if err := runtime.Close(closeCtx); err != nil {
			closeCancel()
			t.Fatalf("关闭 RF1 Runtime: %v", err)
		}
		closeCancel()
		if _, err := runtime.HandleMetaCapability(ctx, request.FromNodeUID, request); !errors.Is(err, metaraft.ErrClosed) {
			t.Fatalf("关闭后 inbound handler 必须参加 Runtime 生命周期并拒绝新调用: %v", err)
		}
	})

	t.Run("RF3 排序来源代际和远端失败", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
		defer cancel()
		network := newProcessNetwork(t, 3)
		runtimes := make([]*Runtime, 3)
		t.Cleanup(func() {
			for i := len(runtimes) - 1; i >= 0; i-- {
				if runtimes[i] == nil {
					continue
				}
				closeCtx, closeCancel := context.WithTimeout(context.Background(), 15*time.Second)
				err := runtimes[i].Close(closeCtx)
				closeCancel()
				if err != nil {
					t.Errorf("关闭 RF3 Runtime %d: %v", i, err)
				}
			}
		})
		for i := range runtimes {
			start := network.startJSON(i)
			options, err := start.options()
			if err != nil {
				t.Fatalf("构造节点 %d 选项: %v", i, err)
			}
			options.DataDir = start.DataDir
			runtimes[i], err = Open(ctx, options)
			if err != nil {
				t.Fatalf("启动节点 %d: %v", i, err)
			}
		}
		for i, runtime := range runtimes {
			waitMetaReadyForCapabilityTest(t, ctx, runtime, uint64(i+1))
		}

		response, err := runtimes[1].observeMetaFormatSupport(ctx)
		if err != nil {
			t.Fatalf("RF3 完整聚合: %v", err)
		}
		assertMetaCapabilityResponse(t, response, string(runtimes[1].options.ClusterUID), string(runtimes[1].options.MetaGroupUID), string(runtimes[1].options.NodeUID), []uint64{1, 2, 3})

		// 阻断一个 peer 的固定连接，确认已验证 voter 仍按 ReplicaID 排列，
		// 失联 voter 只得到 UNKNOWN，另一个远端仍被完整等待并返回。
		network.proxies[2].setBlocked(true)
		response, err = runtimes[0].observeMetaFormatSupport(ctx)
		network.proxies[2].setBlocked(false)
		if err != nil {
			t.Fatalf("单个远端失联不得使查询整体失败: %v", err)
		}
		if !response.GetPartial() || len(response.GetVoters()) != 3 {
			t.Fatalf("远端失联必须保留完整 voter 清单并标为 partial: %+v", response)
		}
		if response.GetVoters()[0].GetReplicaId() != 1 || response.GetVoters()[1].GetReplicaId() != 2 || response.GetVoters()[2].GetReplicaId() != 3 {
			t.Fatalf("voter 未按 ReplicaID 升序返回: %+v", response.GetVoters())
		}
		if response.GetVoters()[2].GetState() != apiv1.MetaFormatProbeState_META_FORMAT_PROBE_STATE_UNKNOWN || len(response.GetVoters()[2].GetDecodableMetaFrameVersions()) != 0 {
			t.Fatalf("失联 voter 必须是无版本的 UNKNOWN: %+v", response.GetVoters()[2])
		}

	})

	t.Run("RF3 在途取消会 join 阻塞的真实 TLS 探测", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
		defer cancel()
		network := newProcessNetwork(t, 3)
		entered := make(chan struct{}, 1)
		serverDone := make(chan struct{}, 1)
		fakeAddress := startBlockingMetaCapabilityPeer(t, network, entered, serverDone)
		for i := 0; i < 2; i++ {
			network.peers[i].Endpoint = network.proxies[i].listener.Addr().String()
		}
		network.peers[2].Endpoint = fakeAddress
		runtimes := make([]*Runtime, 2)
		t.Cleanup(func() {
			for i := len(runtimes) - 1; i >= 0; i-- {
				if runtimes[i] == nil {
					continue
				}
				closeCtx, closeCancel := context.WithTimeout(context.Background(), 15*time.Second)
				err := runtimes[i].Close(closeCtx)
				closeCancel()
				if err != nil {
					t.Errorf("关闭在途取消节点 %d: %v", i, err)
				}
			}
		})
		for i := range runtimes {
			start := network.startJSON(i)
			options, err := start.options()
			if err != nil {
				t.Fatalf("构造节点 %d 选项: %v", i, err)
			}
			options.Peers[2].Endpoint = fakeAddress
			runtimes[i], err = Open(ctx, options)
			if err != nil {
				t.Fatalf("启动节点 %d: %v", i, err)
			}
		}
		for i, runtime := range runtimes {
			waitMetaReadyForCapabilityTest(t, ctx, runtime, uint64(i+1))
		}

		// fake peer 仍使用 processNetwork 为 ReplicaID 3 生成的真实叶子证书，
		// 并要求客户端 TLS 证书；只对新探测路径阻塞，其余 RaftPlane 请求快速 404。
		callCtx, callCancel := context.WithCancel(ctx)
		result := make(chan error, 1)
		go func() {
			_, callErr := runtimes[0].observeMetaFormatSupport(callCtx)
			result <- callErr
		}()
		select {
		case <-entered:
		case <-ctx.Done():
			callCancel()
			t.Fatalf("fake peer 未收到真实 TLS Meta capability 请求: %v", ctx.Err())
		case <-time.After(5 * time.Second):
			callCancel()
			t.Fatal("fake peer 未收到真实 TLS Meta capability 请求")
		}
		callCancel()
		select {
		case callErr := <-result:
			if callErr == nil || !errors.Is(callErr, context.Canceled) {
				t.Fatalf("父 context 取消必须整体失败且保留取消原因: %v", callErr)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("取消后聚合未 join 已启动的远端探测")
		}
		select {
		case <-serverDone:
		case <-time.After(5 * time.Second):
			t.Fatal("父 context 取消未传播到远端 TLS handler")
		}
	})

	t.Run("RF3 并发额度与来源关闭 join 真实 TLS 探测", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
		defer cancel()
		network := newProcessNetwork(t, 3)
		entered := make(chan time.Time, 3)
		releasePeer := make(chan struct{}, 2)
		peerFinished := make(chan bool, 3)
		network.peers[2].Endpoint = startControlledMetaCapabilityPeer(t, network, entered, releasePeer, peerFinished)
		runtimes := make([]*Runtime, 2)
		t.Cleanup(func() {
			for i := len(runtimes) - 1; i >= 0; i-- {
				if runtimes[i] == nil {
					continue
				}
				closeCtx, closeCancel := context.WithTimeout(context.Background(), 15*time.Second)
				err := runtimes[i].Close(closeCtx)
				closeCancel()
				if err != nil {
					t.Errorf("关闭并发额度节点 %d: %v", i, err)
				}
			}
		})
		for i := range runtimes {
			start := network.startJSON(i)
			options, err := start.options()
			if err != nil {
				t.Fatalf("构造并发额度节点 %d 选项: %v", i, err)
			}
			options.Peers[2].Endpoint = network.peers[2].Endpoint
			runtimes[i], err = Open(ctx, options)
			if err != nil {
				t.Fatalf("启动并发额度节点 %d: %v", i, err)
			}
		}
		for i, runtime := range runtimes {
			waitMetaReadyForCapabilityTest(t, ctx, runtime, uint64(i+1))
		}

		results := make(chan error, 2)
		for i := 0; i < 2; i++ {
			go func() {
				_, err := runtimes[0].observeMetaFormatSupport(ctx)
				results <- err
			}()
		}
		for i := 0; i < 2; i++ {
			select {
			case <-entered:
			case <-ctx.Done():
				t.Fatalf("第 %d 个真实 TLS 探测未进入: %v", i+1, ctx.Err())
			case <-time.After(5 * time.Second):
				t.Fatalf("第 %d 个真实 TLS 探测未进入", i+1)
			}
		}
		if _, err := runtimes[0].observeMetaFormatSupport(ctx); !errors.Is(err, auth.ErrResourceLimit) {
			t.Fatalf("两个探测占用额度时第三个查询必须立即 ResourceLimit: %v", err)
		}
		for i := 0; i < 2; i++ {
			releasePeer <- struct{}{}
		}
		for i := 0; i < 2; i++ {
			select {
			case completed := <-peerFinished:
				if !completed {
					t.Fatal("释放额度探测后 fake TLS peer 未完整响应")
				}
			case <-time.After(5 * time.Second):
				t.Fatal("释放额度探测后 fake TLS peer 未结束")
			}
			select {
			case err := <-results:
				if err != nil {
					t.Fatalf("受控 TLS 查询返回失败: %v", err)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("受控 TLS 查询未收尾并释放额度")
			}
		}

		closedResult := make(chan error, 1)
		go func() {
			_, err := runtimes[0].observeMetaFormatSupport(ctx)
			closedResult <- err
		}()
		select {
		case <-entered:
		case <-ctx.Done():
			t.Fatalf("额度释放后第三次探测未进入: %v", ctx.Err())
		case <-time.After(5 * time.Second):
			t.Fatal("额度释放后第三次探测未进入")
		}
		closeCtx, closeCancel := context.WithTimeout(ctx, 10*time.Second)
		closeErr := runtimes[0].Close(closeCtx)
		closeCancel()
		if closeErr != nil {
			t.Fatalf("关闭有在途查询的来源 Runtime: %v", closeErr)
		}
		runtimes[0] = nil
		select {
		case err := <-closedResult:
			if err == nil {
				t.Fatal("来源 Runtime 关闭后在途查询不能成功交付")
			}
		case <-time.After(5 * time.Second):
			t.Fatal("来源 Runtime 关闭未 join 在途聚合")
		}
		select {
		case completed := <-peerFinished:
			if completed {
				t.Fatal("Runtime 关闭前 fake peer 意外成功写出响应")
			}
		case <-time.After(5 * time.Second):
			t.Fatal("来源 Runtime 关闭未取消真实 TLS peer")
		}
	})
}

func TestMetaCapabilityProbeErrorClassification(t *testing.T) {
	timeoutCtx := context.Background()
	canceledCtx, cancelCanceled := context.WithCancel(context.Background())
	cancelCanceled()
	deadlineCtx, cancelDeadline := context.WithDeadline(context.Background(), time.Now().Add(-time.Millisecond))
	defer cancelDeadline()
	if err := deadlineCtx.Err(); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("测试前提错误，父 context deadline 未生效: %v", err)
	}
	defer cancelCanceled()

	for _, test := range []struct {
		name        string
		parent      context.Context
		probeErr    error
		wantReason  apiv1.MetaFormatProbeReason
		wantUnknown bool
	}{
		{name: "子探测 deadline", parent: timeoutCtx, probeErr: context.DeadlineExceeded, wantReason: apiv1.MetaFormatProbeReason_META_FORMAT_PROBE_REASON_TIMEOUT, wantUnknown: true},
		{name: "已认证 404", parent: timeoutCtx, probeErr: raftplane.ErrMetaCapabilityEndpointUnavailable, wantReason: apiv1.MetaFormatProbeReason_META_FORMAT_PROBE_REASON_ENDPOINT_UNAVAILABLE, wantUnknown: true},
		{name: "已认证无效响应", parent: timeoutCtx, probeErr: raftplane.ErrMetaCapabilityInvalidResponse, wantReason: apiv1.MetaFormatProbeReason_META_FORMAT_PROBE_REASON_INVALID_RESPONSE, wantUnknown: true},
		{name: "其他网络传输错误", parent: timeoutCtx, probeErr: fmt.Errorf("dial peer: %w", errors.New("connection reset")), wantReason: apiv1.MetaFormatProbeReason_META_FORMAT_PROBE_REASON_UNREACHABLE, wantUnknown: true},
		{name: "子探测主动取消但父请求仍活动", parent: timeoutCtx, probeErr: context.Canceled, wantReason: apiv1.MetaFormatProbeReason_META_FORMAT_PROBE_REASON_UNREACHABLE, wantUnknown: true},
		{name: "父请求取消", parent: canceledCtx, probeErr: context.Canceled, wantReason: apiv1.MetaFormatProbeReason_META_FORMAT_PROBE_REASON_NONE, wantUnknown: false},
		{name: "父请求整体 deadline", parent: deadlineCtx, probeErr: context.DeadlineExceeded, wantReason: apiv1.MetaFormatProbeReason_META_FORMAT_PROBE_REASON_NONE, wantUnknown: false},
		{name: "父请求取消优先于传输错误", parent: canceledCtx, probeErr: errors.New("connection reset"), wantReason: apiv1.MetaFormatProbeReason_META_FORMAT_PROBE_REASON_NONE, wantUnknown: false},
	} {
		t.Run(test.name, func(t *testing.T) {
			gotReason, gotUnknown := classifyMetaCapabilityProbeError(test.parent, test.probeErr)
			if gotReason != test.wantReason || gotUnknown != test.wantUnknown {
				t.Fatalf("分类结果 reason=%v safeAsUnknown=%t，期望 reason=%v safeAsUnknown=%t", gotReason, gotUnknown, test.wantReason, test.wantUnknown)
			}
		})
	}
}

func TestMetaCapabilityMembershipValidation(t *testing.T) {
	t.Run("快照拒绝 BootID RunID Epoch 变化", func(t *testing.T) {
		baseline := metaCapabilitySnapshot{
			bootID: [16]byte{1}, runID: [16]byte{2}, epoch: 3,
			status: metaraft.Status{Ready: true, Enabled: true, ConfState: raftpb.ConfState{Voters: []uint64{1, 2, 3}}},
		}
		for _, mutate := range []struct {
			name string
			edit func(*metaCapabilitySnapshot)
		}{
			{name: "BootID", edit: func(snapshot *metaCapabilitySnapshot) { snapshot.bootID[0]++ }},
			{name: "RunID", edit: func(snapshot *metaCapabilitySnapshot) { snapshot.runID[0]++ }},
			{name: "Epoch", edit: func(snapshot *metaCapabilitySnapshot) { snapshot.epoch++ }},
		} {
			t.Run(mutate.name, func(t *testing.T) {
				changed := baseline
				mutate.edit(&changed)
				if sameMetaCapabilitySnapshot(baseline, changed) {
					t.Fatalf("来源代际变化必须使快照不匹配: %+v", changed)
				}
			})
		}
	})

	for _, test := range []struct {
		name  string
		peers []metastore.Peer
	}{
		{name: "RF1", peers: []metastore.Peer{{NodeUID: "node-a", ReplicaID: 1}}},
		{name: "RF3", peers: []metastore.Peer{{NodeUID: "node-a", ReplicaID: 1}, {NodeUID: "node-b", ReplicaID: 2}, {NodeUID: "node-c", ReplicaID: 3}}},
	} {
		t.Run(test.name, func(t *testing.T) {
			peers := test.peers
			voters := make([]uint64, len(peers))
			bindings := make(map[uint64]string, len(peers))
			for i, peer := range peers {
				voters[i] = peer.ReplicaID
				bindings[peer.ReplicaID] = string(peer.NodeUID)
			}
			scope := raftplane.GroupScope{Kind: "META", ClusterUID: "cluster", MetaGroupUID: "meta"}
			runID := [16]byte{1}
			const epoch = 4
			state := raftpb.ConfState{Voters: append([]uint64(nil), voters...)}
			registry := newRouteRegistry()
			if err := registry.publish(scope, state, bindings, runID, epoch); err != nil {
				t.Fatalf("构造有效 route: %v", err)
			}
			route, ok := registry.resolve(scope)
			if !ok || !validateMetaCapabilityMembership(peers, state, route, scope, runID, epoch, registry) {
				t.Fatal("完整 fixed ConfState 和当前静态 route 应被接受")
			}

			for _, invalid := range []struct {
				name   string
				mutate func(*raftpb.ConfState, *raftplane.Route, *routeRegistry)
			}{
				{name: "learners", mutate: func(s *raftpb.ConfState, _ *raftplane.Route, _ *routeRegistry) { s.Learners = []uint64{9} }},
				{name: "voters outgoing", mutate: func(s *raftpb.ConfState, _ *raftplane.Route, _ *routeRegistry) { s.VotersOutgoing = []uint64{9} }},
				{name: "learners next", mutate: func(s *raftpb.ConfState, _ *raftplane.Route, _ *routeRegistry) { s.LearnersNext = []uint64{9} }},
				{name: "auto leave", mutate: func(s *raftpb.ConfState, _ *raftplane.Route, _ *routeRegistry) { s.AutoLeave = true }},
				{name: "missing voter", mutate: func(s *raftpb.ConfState, _ *raftplane.Route, _ *routeRegistry) { s.Voters = s.Voters[:len(s.Voters)-1] }},
				{name: "wrong route binding", mutate: func(_ *raftpb.ConfState, r *raftplane.Route, _ *routeRegistry) { r.Bindings[voters[0]] = "other-node" }},
				{name: "extra route binding", mutate: func(_ *raftpb.ConfState, r *raftplane.Route, _ *routeRegistry) { r.Bindings[99] = "extra-node" }},
				{name: "wrong route scope", mutate: func(_ *raftpb.ConfState, r *raftplane.Route, _ *routeRegistry) { r.Scope.MetaGroupUID = "other-meta" }},
				{name: "stale current run", mutate: func(_ *raftpb.ConfState, _ *raftplane.Route, registry *routeRegistry) { registry.remove(scope) }},
				{name: "stale current epoch", mutate: func(_ *raftpb.ConfState, _ *raftplane.Route, registry *routeRegistry) {
					_ = registry.publish(scope, state, bindings, runID, epoch+1)
				}},
			} {
				t.Run(invalid.name, func(t *testing.T) {
					mutatedState := raftpb.ConfState{Voters: append([]uint64(nil), state.Voters...)}
					mutatedRoute := raftplane.Route{Scope: route.Scope, Bindings: make(map[uint64]string, len(route.Bindings))}
					for id, node := range route.Bindings {
						mutatedRoute.Bindings[id] = node
					}
					mutatedRegistry := newRouteRegistry()
					if err := mutatedRegistry.publish(scope, state, bindings, runID, epoch); err != nil {
						t.Fatal(err)
					}
					invalid.mutate(&mutatedState, &mutatedRoute, mutatedRegistry)
					if validateMetaCapabilityMembership(peers, mutatedState, mutatedRoute, scope, runID, epoch, mutatedRegistry) {
						t.Fatalf("不完整 ConfState / 不匹配 route 被接受: %+v %+v", mutatedState, mutatedRoute)
					}
				})
			}
		})
	}
}

func startBlockingMetaCapabilityPeer(t *testing.T, network *processNetwork, entered chan<- struct{}, done chan<- struct{}) string {
	t.Helper()
	leaf, err := tls.X509KeyPair(network.leaves[2].certificate, network.leaves[2].key)
	if err != nil {
		t.Fatal(err)
	}
	root := x509.NewCertPool()
	if !root.AppendCertsFromPEM(network.ca) {
		t.Fatal("fake peer CA 无法加载")
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	var closeOnce sync.Once
	server := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/raft/meta-format/v1" {
			http.NotFound(w, r)
			return
		}
		body, err := io.ReadAll(io.LimitReader(r.Body, (4<<10)+1))
		if err != nil || len(body) == 0 || len(body) > 4<<10 {
			http.Error(w, "invalid Meta capability request body", http.StatusBadRequest)
			return
		}
		closeOnce.Do(func() { close(entered) })
		<-r.Context().Done()
		done <- struct{}{}
	})}
	server.TLSConfig = &tls.Config{Certificates: []tls.Certificate{leaf}, ClientAuth: tls.RequireAndVerifyClientCert, ClientCAs: root, MinVersion: tls.VersionTLS13}
	go func() { _ = server.ServeTLS(listener, "", "") }()
	t.Cleanup(func() {
		closeCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := server.Shutdown(closeCtx); err != nil {
			t.Errorf("关闭 fake Meta capability TLS 服务: %v", err)
		}
	})
	return listener.Addr().String()
}

func waitMetaReadyForCapabilityTest(t *testing.T, ctx context.Context, runtime *Runtime, replicaID uint64) {
	t.Helper()
	for {
		state := runtime.MetaStatus()
		if state.Ready && state.Enabled && state.Fault == nil && len(state.ConfState.Voters) == 3 {
			return
		}
		select {
		case <-ctx.Done():
			t.Fatalf("replica %d Meta 未达到固定 RF3 ConfState: %+v; err=%v", replicaID, state, ctx.Err())
		case <-time.After(10 * time.Millisecond):
		}
	}
}

func assertMetaCapabilityResponse(t *testing.T, response *apiv1.GetMetaFormatSupportResponse, clusterUID, metaGroupUID, sourceNodeUID string, replicaIDs []uint64) {
	t.Helper()
	if response == nil || response.GetClusterUid() != clusterUID || response.GetMetaGroupUid() != metaGroupUID || response.GetPartial() {
		t.Fatalf("聚合响应 scope 或 partial 不正确: %+v", response)
	}
	observation := response.GetObservation()
	if observation == nil || observation.GetSourceNodeUid() != sourceNodeUID || observation.GetMetaGroupUid() != metaGroupUID || observation.GetConsistency() != apiv1.Consistency_CONSISTENCY_EVENTUAL || observation.GetReadIndex() != 0 {
		t.Fatalf("来源必须是本地 EVENTUAL 观察，不能伪造线性 ReadIndex: %+v", observation)
	}
	if response.GetObservedAt() == "" || len(response.GetVoters()) != len(replicaIDs) {
		t.Fatalf("采样时间或 voter 数量不正确: %+v", response)
	}
	for i, voter := range response.GetVoters() {
		if voter.GetReplicaId() != replicaIDs[i] || voter.GetNodeUid() == "" || voter.GetState() != apiv1.MetaFormatProbeState_META_FORMAT_PROBE_STATE_REPORTED || voter.GetReason() != apiv1.MetaFormatProbeReason_META_FORMAT_PROBE_REASON_NONE {
			t.Fatalf("voter 身份、排序或状态不正确: index=%d voter=%+v", i, voter)
		}
		versions := voter.GetDecodableMetaFrameVersions()
		if len(versions) == 0 || versions[0] != 1 {
			t.Fatalf("REPORTED 必须包含从 1 开始的版本列表: %+v", voter)
		}
		for j := 1; j < len(versions); j++ {
			if versions[j] <= versions[j-1] {
				t.Fatalf("版本必须严格递增且唯一: %+v", versions)
			}
		}
	}
}
