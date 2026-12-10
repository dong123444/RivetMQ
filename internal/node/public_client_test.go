package node

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/url"
	"sync"
	"testing"
	"time"

	apiv1 "github.com/dong123444/RivetMQ/api/rivetmq/api/v1"
	"github.com/dong123444/RivetMQ/internal/apicontract"
	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/metastore"
	"github.com/dong123444/RivetMQ/internal/queue"
	"github.com/dong123444/RivetMQ/internal/raftplane"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// dataRuntimeBootstrapReader 使方法尚未实施时仍能得到可编译的行为 RED。
type dataRuntimeBootstrapReader interface {
	ReadNodeBootstrap(context.Context) (raftplane.BootstrapResponse, error)
}

type dataNodeActivator interface {
	ActivateDataNode(context.Context, meta.AdminContext, meta.InitReceipt) (meta.Result, error)
}

func dataActivationFixture(t *testing.T, badAddress bool) (*Runtime, *Runtime, meta.InitReceipt) {
	t.Helper()
	network := newProcessNetwork(t, 2)
	if badAddress {
		network.peers[1].Endpoint = freeProcessLoopbackAddress(t)
	}
	a := openDataRuntimeFixture(t, dataRuntimeOptions(t, network, 0, 1))
	d := openDataRuntimeFixture(t, dataRuntimeOptions(t, network, 1, 1))
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	for !a.MetaStatus().Ready {
		if ctx.Err() != nil {
			t.Fatal(ctx.Err())
		}
		time.Sleep(20 * time.Millisecond)
	}
	p := network.peers[1]
	cmd := meta.Command{Kind: meta.CmdEnrollDataNode, ClusterUID: a.options.ClusterUID, MetaGroupUID: a.options.MetaGroupUID,
		Admin: &meta.AdminContext{ActionID: "network-enroll", Principal: "test", Reason: "反向挑战前置"}, EnrollDataNode: &meta.EnrollDataNodeInput{NodeUID: d.options.NodeUID, Endpoints: meta.EndpointSet{Raft: p.Endpoint}, Binding: meta.CertificateBinding{SAN: p.SAN, Fingerprint: p.Fingerprint}}}
	proposal, err := a.meta.Load().Propose(ctx, cmd)
	if err != nil {
		t.Fatal(err)
	}
	select {
	case outcome := <-proposal.Done:
		if outcome.Err != nil || outcome.Result.Code != meta.CodeApplied {
			t.Fatalf("登记失败:%+v", outcome)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	receipt, err := d.localInitReceipt(ctx, [16]byte{7})
	if err != nil {
		t.Fatal(err)
	}
	return a, d, receipt
}

func TestDataNetworkActivationRequiresReverseChallengeAndStableAction(t *testing.T) {
	a, d, receipt := dataActivationFixture(t, false)
	activate, ok := any(a).(dataNodeActivator)
	if !ok {
		t.Fatal("controller缺少受控反向挑战激活入口")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	admin := meta.AdminContext{ActionID: "network-activate", Principal: "test", Reason: "验证反向可达"}
	bad := receipt
	bad.BootID[0] ^= 1
	badAdmin := admin
	badAdmin.ActionID = "network-wrong-boot"
	if _, err := activate.ActivateDataNode(ctx, badAdmin, bad); err == nil {
		t.Fatal("错误D BootID通过挑战")
	}
	_, err := a.ReadMeta(ctx, metastore.Query{Kind: metastore.QueryNode, NodeUID: d.options.NodeUID})
	if err != nil {
		t.Fatal(err)
	}
	result, err := activate.ActivateDataNode(ctx, admin, receipt)
	if err != nil || result.Code != meta.CodeApplied || result.NodeUID != d.options.NodeUID || result.Revision != 2 {
		t.Fatalf("真实代理映射D未通过网络挑战激活:result=%+v err=%v", result, err)
	}
	// 原回执保留不变，已完成动作查询返回首次结果，无需D继续在线。
	closeCtx, closeCancel := context.WithTimeout(ctx, 3*time.Second)
	defer closeCancel()
	if err := d.Close(closeCtx); err != nil {
		t.Fatal(err)
	}
	replayed, err := activate.ActivateDataNode(ctx, admin, receipt)
	if err != nil || replayed != result {
		t.Fatalf("同动作未核实首次结果: result=%+v err=%v", replayed, err)
	}
	conflicting := receipt
	conflicting.Capacity++
	if _, err := activate.ActivateDataNode(ctx, admin, conflicting); err == nil {
		t.Fatal("同Action不同原回执未冲突")
	}
	if d.registered.Load() || d.authInstalled.Load() {
		t.Fatal("激活意外授予服务资格")
	}
}

func TestDataNetworkActivationRejectsUnreachableAdvertisedAddress(t *testing.T) {
	a, d, receipt := dataActivationFixture(t, true)
	activate, ok := any(a).(dataNodeActivator)
	if !ok {
		t.Fatal("缺少受控激活入口")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	admin := meta.AdminContext{ActionID: "unreachable-activation", Principal: "test", Reason: "不可达公布地址"}
	if _, err := activate.ActivateDataNode(ctx, admin, receipt); err == nil {
		t.Fatal("仅本机回执使不可达D激活")
	}
	proof, err := a.ReadMeta(ctx, metastore.Query{Kind: metastore.QueryNode, NodeUID: d.options.NodeUID})
	if err != nil || proof.Value.Node == nil || proof.Value.Node.State != meta.NodeJoining {
		t.Fatalf("反向失败仍改变节点状态:%+v err=%v", proof.Value, err)
	}
	proof, err = a.ReadMeta(ctx, metastore.Query{Kind: metastore.QueryAction, ActionID: admin.ActionID})
	if err != nil || proof.Value.Found {
		t.Fatalf("反向失败消耗了激活动作:%+v err=%v", proof.Value, err)
	}
}

func TestDataNetworkActivationRejectsFollowerAndLostQuorum(t *testing.T) {
	network := newProcessNetwork(t, 4)
	b := openDataRuntimeFixture(t, dataRuntimeOptions(t, network, 1, 3))
	c := openDataRuntimeFixture(t, dataRuntimeOptions(t, network, 2, 3))
	d := openDataRuntimeFixture(t, dataRuntimeOptions(t, network, 3, 3))
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	var leader, follower *Runtime
	for leader == nil {
		if b.MetaStatus().Ready && c.MetaStatus().Ready {
			if b.MetaStatus().Leader {
				leader, follower = b, c
			} else if c.MetaStatus().Leader {
				leader, follower = c, b
			}
		}
		if ctx.Err() != nil {
			t.Fatal(ctx.Err())
		}
		time.Sleep(20 * time.Millisecond)
	}
	p := network.peers[3]
	cmd := meta.Command{Kind: meta.CmdEnrollDataNode, ClusterUID: leader.options.ClusterUID, MetaGroupUID: leader.options.MetaGroupUID,
		Admin: &meta.AdminContext{ActionID: "rf3-network-enroll", Principal: "test", Reason: "quorum验证"}, EnrollDataNode: &meta.EnrollDataNodeInput{NodeUID: d.options.NodeUID, Endpoints: meta.EndpointSet{Raft: p.Endpoint}, Binding: meta.CertificateBinding{SAN: p.SAN, Fingerprint: p.Fingerprint}}}
	proposal, err := leader.meta.Load().Propose(ctx, cmd)
	if err != nil {
		t.Fatal(err)
	}
	select {
	case outcome := <-proposal.Done:
		if outcome.Err != nil || outcome.Result.Code != meta.CodeApplied {
			t.Fatalf("登记失败:%+v", outcome)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	receipt, err := d.localInitReceipt(ctx, [16]byte{8})
	if err != nil {
		t.Fatal(err)
	}
	admin := meta.AdminContext{ActionID: "rf3-network-activate", Principal: "test", Reason: "禁止无多数派激活"}
	activateFollower, ok := any(follower).(dataNodeActivator)
	if !ok {
		t.Fatal("缺少受控激活方法")
	}
	if _, err := activateFollower.ActivateDataNode(ctx, admin, receipt); err == nil {
		t.Fatal("follower接纳激活")
	}
	for i, p := range network.peers[:3] {
		if p.NodeUID != string(leader.options.NodeUID) {
			network.proxies[i].setBlocked(true)
		}
	}
	activateLeader, ok := any(leader).(dataNodeActivator)
	if !ok {
		t.Fatal("缺少受控激活方法")
	}
	short, stop := context.WithTimeout(ctx, time.Second)
	defer stop()
	if result, err := activateLeader.ActivateDataNode(short, admin, receipt); err == nil || result.Code == meta.CodeApplied {
		t.Fatalf("无quorum确认激活: %+v err=%v", result, err)
	}
	local, err := leader.meta.Load().ReadLocal(ctx, metastore.Query{Kind: metastore.QueryNode, NodeUID: d.options.NodeUID})
	if err != nil || local.Value.Node == nil || local.Value.Node.State != meta.NodeJoining {
		t.Fatalf("未提交激活改变本地节点:%+v err=%v", local, err)
	}
}

func TestDataOnlyInitReceiptRequiresCurrentActualSelfFacts(t *testing.T) {
	network := newProcessNetwork(t, 2)
	a := openDataRuntimeFixture(t, dataRuntimeOptions(t, network, 0, 1))
	d := openDataRuntimeFixture(t, dataRuntimeOptions(t, network, 1, 1))
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	for !a.MetaStatus().Ready {
		if ctx.Err() != nil {
			t.Fatal(ctx.Err())
		}
		time.Sleep(20 * time.Millisecond)
	}
	nonce := [16]byte{9}
	if receipt, err := d.localInitReceipt(ctx, nonce); err == nil || receipt != (meta.InitReceipt{}) {
		t.Fatalf("未登记D不得凭默认revision生成初始化回执: receipt=%+v err=%v", receipt, err)
	}
	peer := network.peers[1]
	apply := func(command meta.Command) meta.Result {
		t.Helper()
		proposal, err := a.meta.Load().Propose(ctx, command)
		if err != nil {
			t.Fatal(err)
		}
		select {
		case outcome := <-proposal.Done:
			if outcome.Err != nil || outcome.Result.Code != meta.CodeApplied {
				t.Fatalf("内部前置命令失败: %+v", outcome)
			}
			return outcome.Result
		case <-ctx.Done():
			t.Fatal(ctx.Err())
			return meta.Result{}
		}
	}
	command := meta.Command{Kind: meta.CmdEnrollDataNode, ClusterUID: a.options.ClusterUID, MetaGroupUID: a.options.MetaGroupUID,
		Admin:          &meta.AdminContext{ActionID: "init-enroll", Principal: "test", Reason: "验证真实内部端点"},
		EnrollDataNode: &meta.EnrollDataNodeInput{NodeUID: d.options.NodeUID, Endpoints: meta.EndpointSet{Raft: peer.Endpoint}, Binding: meta.CertificateBinding{SAN: peer.SAN, Fingerprint: peer.Fingerprint}}}
	apply(command)
	// 更新当前revision后再取回执，不能继续使用首次登记或默认版本。
	update := meta.Command{Kind: meta.CmdUpdateNodeEndpoints, ClusterUID: a.options.ClusterUID, MetaGroupUID: a.options.MetaGroupUID,
		Admin:               &meta.AdminContext{ActionID: "init-update", Principal: "test", Reason: "推进当前revision"},
		UpdateNodeEndpoints: &meta.UpdateNodeEndpointsInput{NodeUID: d.options.NodeUID, ExpectedRevision: 1, Endpoints: command.EnrollDataNode.Endpoints, Binding: command.EnrollDataNode.Binding}}
	apply(update)
	receipt, err := d.localInitReceipt(ctx, nonce)
	if err != nil || receipt.Revision != 2 || receipt.NodeUID != d.options.NodeUID || receipt.Endpoints != command.EnrollDataNode.Endpoints || receipt.Binding != command.EnrollDataNode.Binding || receipt.BootID != d.BootID() || receipt.Nonce != nonce || receipt.Validate() != nil {
		t.Fatalf("回执未绑定本机实际端点及当前revision: %+v err=%v", receipt, err)
	}
	// 仅受信测试驱动内部提议，尚无生产远程激活入口。
	activate := meta.Command{Kind: meta.CmdActivateNode, ClusterUID: a.options.ClusterUID, MetaGroupUID: a.options.MetaGroupUID,
		Admin:        &meta.AdminContext{ActionID: "init-activate", Principal: "test", Reason: "验证真实回执可应用"},
		ActivateNode: &meta.ActivateNodeInput{NodeUID: d.options.NodeUID, ExpectedRevision: 2, Receipt: receipt}}
	if result := apply(activate); result.Revision != 3 {
		t.Fatalf("激活revision不符: %+v", result)
	}
	if d.registered.Load() || d.authInstalled.Load() || d.externalReady() == nil {
		t.Fatal("初始化回执或ACTIVE意外授予服务资格")
	}
	update.Admin.ActionID = "init-mismatch"
	update.UpdateNodeEndpoints.ExpectedRevision = 3
	update.UpdateNodeEndpoints.Endpoints.Client = freeProcessLoopbackAddress(t)
	apply(update)
	if receipt, err := d.localInitReceipt(ctx, nonce); err == nil || receipt != (meta.InitReceipt{}) {
		t.Fatalf("未监听公共端点不能复制成回执: %+v err=%v", receipt, err)
	}
	if _, err := d.localInitReceipt(ctx, [16]byte{}); err == nil {
		t.Fatal("零nonce未拒绝")
	}
}

func dataRuntimeOptions(t *testing.T, network *processNetwork, index, controllers int) Options {
	t.Helper()
	start := network.startJSON(index)
	metaPeers := make([]metastore.Peer, controllers)
	for i := range metaPeers {
		metaPeers[i] = metastore.Peer{NodeUID: meta.NodeUID(network.peers[i].NodeUID), ReplicaID: uint64(i + 1)}
	}
	peers := append([]raftplane.Peer(nil), network.peers[:controllers]...)
	if index >= controllers {
		peers = append(peers, network.peers[index])
	}
	return Options{ClusterUID: meta.ClusterUID(start.ClusterUID), MetaGroupUID: meta.MetaGroupUID(start.MetaGroupUID), NodeUID: meta.NodeUID(start.NodeUID),
		MetaPeers: metaPeers, Peers: peers, DataDir: shortNodeRoot(t), ListenAddress: start.ListenAddress,
		DevelopmentSingleNode: controllers == 1, DevelopmentSingleHost: true, CA: start.CA, Certificate: start.Certificate, Key: start.Key}
}

func openDataRuntimeFixture(t *testing.T, options Options) *Runtime {
	t.Helper()
	r, err := Open(context.Background(), options)
	if err != nil {
		t.Fatalf("启动真实 Runtime %s 失败: %v", options.NodeUID, err)
	}
	// 协议夹具显式控制中间状态，自动调度由独立纵向用例开启。
	r.serviceDataPausedForTest.Store(true)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := r.Close(ctx); err != nil {
			t.Errorf("关闭 Runtime %s 失败: %v", options.NodeUID, err)
		}
	})
	return r
}

func enrollDataRuntimeFixture(t *testing.T, ctx context.Context, controller *Runtime, network *processNetwork, dataIndex int) {
	t.Helper()
	peer := network.peers[dataIndex]
	command := meta.Command{Kind: meta.CmdEnrollDataNode, ClusterUID: controller.options.ClusterUID, MetaGroupUID: controller.options.MetaGroupUID,
		Admin: &meta.AdminContext{ActionID: "data-runtime-enroll", Principal: "test", Reason: "验证纯数据节点引导"},
		EnrollDataNode: &meta.EnrollDataNodeInput{NodeUID: meta.NodeUID(peer.NodeUID),
			Endpoints: meta.EndpointSet{Client: freeProcessLoopbackAddress(t), Admin: freeProcessLoopbackAddress(t), Raft: peer.Endpoint},
			Binding:   meta.CertificateBinding{SAN: peer.SAN, Fingerprint: peer.Fingerprint}, FaultDomain: peer.FaultDomain}}
	proposal, err := controller.meta.Load().Propose(ctx, command)
	if err != nil {
		t.Fatal(err)
	}
	select {
	case outcome := <-proposal.Done:
		if outcome.Err != nil || outcome.Result.Code != meta.CodeApplied {
			t.Fatalf("内部登记未完成: %+v", outcome)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
}

func TestDataOnlyRuntimeReadsOwnEnrollmentWithoutAuthority(t *testing.T) {
	network := newProcessNetwork(t, 2)
	a := openDataRuntimeFixture(t, dataRuntimeOptions(t, network, 0, 1))
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	for !a.MetaStatus().Ready {
		if ctx.Err() != nil {
			t.Fatal(ctx.Err())
		}
		time.Sleep(20 * time.Millisecond)
	}
	d := openDataRuntimeFixture(t, dataRuntimeOptions(t, network, 1, 1))
	reader, ok := any(d).(dataRuntimeBootstrapReader)
	if !ok {
		t.Fatal("纯数据 Runtime 缺少 ReadNodeBootstrap 受限读取入口")
	}
	if response, err := reader.ReadNodeBootstrap(ctx); err == nil || response.Proof != nil {
		t.Fatalf("未登记节点获得引导证明: response=%+v err=%v", response, err)
	}
	enrollDataRuntimeFixture(t, ctx, a, network, 1)
	response, err := reader.ReadNodeBootstrap(ctx)
	if err != nil || response.Proof == nil || response.Proof.Value.BootstrapNode.Node.UID != d.options.NodeUID || response.CallerBootID != d.BootID() || response.Proof.Value.BootstrapNode.Node.State != meta.NodeJoining {
		t.Fatalf("实际 D Runtime 未取得自身当前 JOINING 事实: response=%+v err=%v", response, err)
	}
	if d.meta.Load() != nil || d.MetaStatus().Enabled || d.registered.Load() || d.authInstalled.Load() || d.externalReady() == nil || len(d.groups) != 0 {
		t.Fatal("只读引导意外创建了 Meta、副本或服务资格")
	}
	if _, err := d.controlHeader(string(a.options.NodeUID), [16]byte{1}); err == nil {
		t.Fatal("D 获得了伪造的 Meta 控制发送身份")
	}
	if _, err := d.ReadMeta(ctx, metastore.Query{Kind: metastore.QueryMeta}); err == nil {
		t.Fatal("D 未经授权获得普通 Meta 查询入口")
	}
	if _, err := d.ProposeMeta(ctx, meta.Command{}); err == nil {
		t.Fatal("D 获得本机 Meta 提议入口")
	}
	if err := d.ReconcileQueue(ctx, "unassigned"); err == nil {
		t.Fatal("D 未经授权创建分区")
	}
	controllerReader, ok := any(a).(dataRuntimeBootstrapReader)
	if !ok {
		t.Fatal("Runtime 未实现受限读取方法")
	}
	if response, err := controllerReader.ReadNodeBootstrap(ctx); err == nil || response.Proof != nil {
		t.Fatal("controller 不应使用 data-only 引导入口")
	}
	if response, err := reader.ReadNodeBootstrap(nil); err == nil || response.Proof != nil {
		t.Fatal("nil context 未被拒绝")
	}
	canceled, stop := context.WithCancel(ctx)
	stop()
	if response, err := reader.ReadNodeBootstrap(canceled); err == nil || response.Proof != nil {
		t.Fatal("已取消读取返回了证明")
	}
}

func TestDataOnlyRuntimeBootstrapSkipsOfflineFirstController(t *testing.T) {
	network := newProcessNetwork(t, 4)
	// 首 seed 接受 TCP 后始终不完成 TLS，证明它不会耗尽整个引导期限。
	holdDataRuntimeTLS(t, network.listen[0])
	b := openDataRuntimeFixture(t, dataRuntimeOptions(t, network, 1, 3))
	c := openDataRuntimeFixture(t, dataRuntimeOptions(t, network, 2, 3))
	d := openDataRuntimeFixture(t, dataRuntimeOptions(t, network, 3, 3))
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	var leader *Runtime
	for leader == nil {
		for _, r := range []*Runtime{b, c} {
			if s := r.MetaStatus(); s.Ready && s.Leader {
				leader = r
			}
		}
		if ctx.Err() != nil {
			t.Fatal(ctx.Err())
		}
		time.Sleep(20 * time.Millisecond)
	}
	enrollDataRuntimeFixture(t, ctx, leader, network, 3)
	reader, ok := any(d).(dataRuntimeBootstrapReader)
	if !ok {
		t.Fatal("缺少纯数据 Runtime 引导读取")
	}
	readCtx, readCancel := context.WithTimeout(ctx, 3*time.Second)
	defer readCancel()
	response, err := reader.ReadNodeBootstrap(readCtx)
	if err != nil || response.Proof == nil || response.FromNodeUID == network.peers[0].NodeUID || response.Proof.Value.BootstrapNode.Node.UID != d.options.NodeUID {
		t.Fatalf("首 controller 离线阻塞其余 quorum 引导: response=%+v err=%v", response, err)
	}
}

func holdDataRuntimeTLS(t *testing.T, address string) {
	t.Helper()
	listener, err := net.Listen("tcp", address)
	if err != nil {
		t.Fatal(err)
	}
	var mu sync.Mutex
	var conns []net.Conn
	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			mu.Lock()
			if len(conns) < 128 {
				conns = append(conns, conn)
			} else {
				_ = conn.Close()
			}
			mu.Unlock()
		}
	}()
	t.Cleanup(func() {
		_ = listener.Close()
		<-done
		mu.Lock()
		defer mu.Unlock()
		for _, conn := range conns {
			_ = conn.Close()
		}
	})
}

func TestDataOnlyRuntimeCloseCancelsBootstrapHandshake(t *testing.T) {
	network := newProcessNetwork(t, 2)
	listener, err := net.Listen("tcp", network.listen[0])
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = listener.Close() })
	accepted := make(chan net.Conn, 1)
	go func() {
		conn, err := listener.Accept()
		if err == nil {
			accepted <- conn
		}
	}()
	options := dataRuntimeOptions(t, network, 1, 1)
	d := openDataRuntimeFixture(t, options)
	reader, ok := any(d).(dataRuntimeBootstrapReader)
	if !ok {
		t.Fatal("缺少受限读取方法")
	}
	result := make(chan error, 1)
	go func() { _, err := reader.ReadNodeBootstrap(context.Background()); result <- err }()
	select {
	case conn := <-accepted:
		defer conn.Close()
	case <-time.After(3 * time.Second):
		t.Fatal("引导请求未到达不响应的 TLS 对端")
	}
	// 小于默认三秒握手期限，证明退出来自 Close 取消而非网络自然超时。
	ctx, cancel := context.WithTimeout(context.Background(), 1500*time.Millisecond)
	defer cancel()
	if err := d.Close(ctx); err != nil {
		t.Fatalf("Close 未取消并 join 正在握手的引导读取: %v", err)
	}
	select {
	case err := <-result:
		if err == nil {
			t.Fatal("关闭期间的读取返回成功")
		}
	case <-ctx.Done():
		t.Fatal("Close 返回后引导工作仍未退出")
	}
}

func TestRuntimeTLSBootstrapNodeAfterEnrollment(t *testing.T) {
	network := newProcessNetwork(t, 4)
	start := network.startJSON(0)
	start.MetaPeers = start.MetaPeers[:1]
	start.Peers = start.Peers[:1]
	// process fixture 固定按 RF3 校验；此处直接构造显式 RF1 选项。
	options := Options{ClusterUID: meta.ClusterUID(start.ClusterUID), NodeUID: meta.NodeUID(start.NodeUID),
		MetaGroupUID: meta.MetaGroupUID(start.MetaGroupUID), MetaPeers: []metastore.Peer{{NodeUID: meta.NodeUID(start.MetaPeers[0].NodeUID), ReplicaID: start.MetaPeers[0].ReplicaID}},
		Peers: network.peers[:1], DataDir: shortNodeRoot(t), ListenAddress: start.ListenAddress,
		DevelopmentSingleNode: true, DevelopmentSingleHost: true, CA: start.CA, Certificate: start.Certificate, Key: start.Key}
	runtime, err := Open(context.Background(), options)
	if err != nil {
		t.Fatalf("启动 RF1 控制节点失败: %v", err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := runtime.Close(ctx); err != nil {
			t.Errorf("关闭控制节点失败: %v", err)
		}
	})
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	deadline := time.Now().Add(10 * time.Second)
	for !runtime.MetaStatus().Ready && time.Now().Before(deadline) {
		time.Sleep(20 * time.Millisecond)
	}
	if !runtime.MetaStatus().Ready || !runtime.MetaStatus().Leader {
		t.Fatalf("RF1 控制节点未就绪: %+v", runtime.MetaStatus())
	}
	d := network.leaves[3]
	dPeer := network.peers[3]
	clientIdentity := raftplane.Identity{ClusterUID: string(options.ClusterUID), NodeUID: dPeer.NodeUID,
		MetaBootstrapDigest: options.metaBootstrapDigest(), CA: network.ca, Certificate: d.certificate, Key: d.key,
		Peers: []raftplane.Peer{options.Peers[0], dPeer}}
	client, err := raftplane.NewClient(clientIdentity, options.Limits)
	if err != nil {
		t.Fatalf("创建无 Meta 身份的 D 客户端失败: %v", err)
	}
	t.Cleanup(func() {
		closeCtx, closeCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer closeCancel()
		_ = client.Close(closeCtx)
	})
	request := raftplane.BootstrapRequest{ClusterUID: string(options.ClusterUID), MetaGroupUID: string(options.MetaGroupUID),
		FromNodeUID: dPeer.NodeUID, ToNodeUID: string(options.NodeUID), ControllerReplicaID: options.MetaPeers[0].ReplicaID,
		FromBootID: [16]byte{1}, Nonce: [16]byte{2}, MetaBootstrapDigest: options.metaBootstrapDigest()}
	if _, err := client.BootstrapNode(ctx, request); err == nil {
		t.Fatal("尚未登记的 D 不应完成引导读取")
	}
	command := meta.Command{Kind: meta.CmdEnrollDataNode, ClusterUID: options.ClusterUID, MetaGroupUID: options.MetaGroupUID,
		Admin: &meta.AdminContext{ActionID: "bootstrap-tls-enroll-d", Principal: "test", Reason: "bootstrap TLS test"},
		EnrollDataNode: &meta.EnrollDataNodeInput{NodeUID: meta.NodeUID(dPeer.NodeUID),
			Endpoints: meta.EndpointSet{Client: freeProcessLoopbackAddress(t), Admin: freeProcessLoopbackAddress(t), Raft: dPeer.Endpoint},
			Binding:   meta.CertificateBinding{SAN: dPeer.SAN, Fingerprint: dPeer.Fingerprint}, FaultDomain: "test-zone"}}
	proposal, err := runtime.meta.Load().Propose(ctx, command)
	if err != nil {
		t.Fatalf("提交登记 D 失败: proposal=%+v err=%v", proposal, err)
	}
	select {
	case outcome := <-proposal.Done:
		if outcome.Err != nil || outcome.Result.Code != meta.CodeApplied {
			t.Fatalf("通过本机 Meta runner 登记 D 失败: outcome=%+v", outcome)
		}
	case <-ctx.Done():
		t.Fatalf("等待登记 D 完成超时: %v", ctx.Err())
	}
	response, err := client.BootstrapNode(ctx, request)
	if err != nil {
		t.Fatalf("登记后同一控制监听器应允许 BootstrapNode: %v", err)
	}
	if response.ToNodeUID != dPeer.NodeUID || response.FromNodeUID != string(options.NodeUID) || response.Proof == nil ||
		!response.Proof.Value.Found || response.Proof.Value.BootstrapNode == nil || response.Proof.Value.BootstrapNode.Node.State != meta.NodeJoining ||
		response.Proof.RequestID != request.Nonce {
		t.Fatalf("引导读取未返回 D 自身 JOINING 与原 nonce proof: %+v", response)
	}
}

func TestRuntimeTLSBootstrapNodeRejectsFollowerAndLostQuorum(t *testing.T) {
	network := newProcessNetwork(t, 4)
	runtimes := make([]*Runtime, 3)
	options := make([]Options, 3)
	for i := 0; i < 3; i++ {
		start := network.startJSON(i)
		start.MetaPeers = start.MetaPeers[:3]
		start.Peers = start.Peers[:3]
		var err error
		options[i], err = start.options()
		if err != nil {
			t.Fatalf("构造 controller %d options 失败: %v", i, err)
		}
		options[i].DataDir = shortNodeRoot(t)
		runtimes[i], err = Open(context.Background(), options[i])
		if err != nil {
			t.Fatalf("启动 controller %d 失败: %v", i, err)
		}
		runtime := runtimes[i]
		t.Cleanup(func() {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			if err := runtime.Close(ctx); err != nil {
				t.Errorf("关闭 controller 失败: %v", err)
			}
		})
	}
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
	defer cancel()
	leader := -1
	deadline := time.Now().Add(25 * time.Second)
	for time.Now().Before(deadline) {
		count := 0
		candidate := -1
		allReady := true
		for i, runtime := range runtimes {
			status := runtime.MetaStatus()
			allReady = allReady && status.Ready
			if status.Ready && status.Leader && status.LeaderID == options[i].MetaPeers[i].ReplicaID {
				candidate = i
				count++
			}
		}
		if count == 1 && allReady {
			leader = candidate
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if leader < 0 {
		t.Fatalf("RF3 没有形成唯一 ready leader: %+v %+v %+v", runtimes[0].MetaStatus(), runtimes[1].MetaStatus(), runtimes[2].MetaStatus())
	}
	d := network.leaves[3]
	dPeer := network.peers[3]
	client, err := raftplane.NewClient(raftplane.Identity{ClusterUID: string(options[leader].ClusterUID), NodeUID: dPeer.NodeUID,
		MetaBootstrapDigest: options[leader].metaBootstrapDigest(), CA: network.ca, Certificate: d.certificate, Key: d.key,
		Peers: append(append([]raftplane.Peer(nil), network.peers[:3]...), dPeer)}, options[leader].Limits)
	if err != nil {
		t.Fatalf("创建 D bootstrap client 失败: %v", err)
	}
	t.Cleanup(func() {
		closeCtx, closeCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer closeCancel()
		_ = client.Close(closeCtx)
	})
	command := meta.Command{Kind: meta.CmdEnrollDataNode, ClusterUID: options[leader].ClusterUID, MetaGroupUID: options[leader].MetaGroupUID,
		Admin: &meta.AdminContext{ActionID: "bootstrap-follower-enroll-d", Principal: "test", Reason: "bootstrap follower test"},
		EnrollDataNode: &meta.EnrollDataNodeInput{NodeUID: meta.NodeUID(dPeer.NodeUID),
			Endpoints: meta.EndpointSet{Client: freeProcessLoopbackAddress(t), Admin: freeProcessLoopbackAddress(t), Raft: dPeer.Endpoint},
			Binding:   meta.CertificateBinding{SAN: dPeer.SAN, Fingerprint: dPeer.Fingerprint}, FaultDomain: "test-zone"}}
	proposal, err := runtimes[leader].meta.Load().Propose(ctx, command)
	if err != nil {
		t.Fatalf("提交登记 D 失败: %v", err)
	}
	select {
	case outcome := <-proposal.Done:
		if outcome.Err != nil || outcome.Result.Code != meta.CodeApplied {
			t.Fatalf("登记 D 未 Applied: %+v", outcome)
		}
	case <-ctx.Done():
		t.Fatalf("等待登记 D 超时: %v", ctx.Err())
	}
	makeRequest := func(target int, nonce byte) raftplane.BootstrapRequest {
		return raftplane.BootstrapRequest{ClusterUID: string(options[target].ClusterUID), MetaGroupUID: string(options[target].MetaGroupUID),
			FromNodeUID: dPeer.NodeUID, ToNodeUID: string(options[target].NodeUID), ControllerReplicaID: options[target].MetaPeers[target].ReplicaID,
			FromBootID: [16]byte{1}, Nonce: [16]byte{nonce}, MetaBootstrapDigest: options[target].metaBootstrapDigest()}
	}
	if response, err := client.BootstrapNode(ctx, makeRequest(leader, 3)); err != nil || response.Proof == nil || !response.Proof.Value.Found {
		t.Fatalf("登记后 leader bootstrap 应成功: response=%+v err=%v", response, err)
	}
	follower := (leader + 1) % 3
	// 先确认 follower 已应用登记，排除因未知 TLS 身份而拒绝的假阳性。
	for {
		local, err := runtimes[follower].meta.Load().ReadLocal(ctx, metastore.Query{Kind: metastore.QueryNodeBootstrap, NodeUID: meta.NodeUID(dPeer.NodeUID)})
		if err != nil {
			t.Fatal(err)
		}
		if local.Value.Found {
			break
		}
		if ctx.Err() != nil {
			t.Fatal(ctx.Err())
		}
		time.Sleep(20 * time.Millisecond)
	}
	if runtimes[follower].MetaStatus().Leader {
		t.Fatal("目标 follower 在验证前已成为 leader")
	}
	if response, err := client.BootstrapNode(ctx, makeRequest(follower, 4)); err == nil || response.Proof != nil {
		t.Fatalf("follower 不应转发 bootstrap，也不得返回 proof: response=%+v err=%v", response, err)
	}
	for i := range network.proxies {
		if i != leader {
			network.proxies[i].setBlocked(true)
		}
	}
	shortCtx, shortCancel := context.WithTimeout(context.Background(), time.Second)
	defer shortCancel()
	if response, err := client.BootstrapNode(shortCtx, makeRequest(leader, 5)); err == nil || response.Proof != nil {
		t.Fatalf("失去 quorum 后 leader 不应返回 bootstrap/stale proof: response=%+v err=%v", response, err)
	}
}

func TestPublicDescribeClusterReturnsLeaderHintFromOneTLSProof(t *testing.T) {
	f := newPublicRuntimeFixture(t)
	client, _, ctx := f.adminClient(t)
	response, err := client.DescribeCluster(ctx, &apiv1.DescribeClusterRequest{ClusterUid: string(f.options.ClusterUID)})
	if err != nil {
		t.Fatalf("TLS Admin.DescribeCluster 调用失败: %v", err)
	}
	if response.GetClusterUid() != string(f.options.ClusterUID) || len(response.GetNodes()) != 1 || response.GetNodes()[0].GetNodeUid() != string(f.options.NodeUID) {
		t.Fatalf("DescribeCluster 未返回权威完整节点列表: %+v", response)
	}
	if response.GetObservation() == nil || response.GetObservation().GetConsistency() != apiv1.Consistency_CONSISTENCY_LINEARIZABLE || response.GetObservation().GetReadIndex() == 0 {
		t.Fatalf("DescribeCluster 缺少单次 Meta ReadIndex proof: %+v", response.GetObservation())
	}
	endpoint := response.GetNodes()[0]
	initialCatalog := f.options.initialCatalog()
	attrs := endpoint.GetAttributes()
	if attrs == nil || attrs.GetSource() != "CONTROL_CATALOG" || attrs.GetFaultDomain() != initialCatalog.Members[0].FaultDomain || !attrs.GetController() || !attrs.GetData() {
		t.Fatalf("TLS目录属性不匹配: %+v", attrs)
	}
	if endpoint.GetRevision() == 0 || response.GetObservation().GetReadIndex() > response.GetObservation().GetAppliedIndex() {
		t.Fatalf("目录属性缺少当前revision或线性读位置: endpoint=%+v observation=%+v", endpoint, response.GetObservation())
	}
	// SDK 查询必须从同一公开属性语义解析出同样的角色、来源与故障域。
	sdk := newPublicOperationSDK(t, f)
	sdkDescription, sdkErr := sdk.Admin().DescribeCluster(ctx)
	if sdkErr != nil {
		t.Fatalf("SDK DescribeCluster 失败: %v", sdkErr)
	}
	if len(sdkDescription.Nodes) != 1 || sdkDescription.Nodes[0].Attributes == nil || sdkDescription.Nodes[0].Attributes.Source != "CONTROL_CATALOG" || sdkDescription.Nodes[0].Attributes.FaultDomain != initialCatalog.Members[0].FaultDomain {
		t.Fatalf("SDK未解析当前目录属性: %+v", sdkDescription)
	}
	adminURL, parseErr := url.Parse(f.runtime.PublicEndpoints().Admin)
	if parseErr != nil || response.GetMetaLeaderNodeUid() != string(f.options.NodeUID) || response.GetMetaLeaderTerm() == 0 || response.GetMetaLeaderAdminEndpoint() != adminURL.Host {
		t.Fatalf("Meta leader hint 缺少真实 peer、term 或 endpoint: %+v", response)
	}
}

func TestPublicClientAllowsPublishOnlyAndConsumeOnlyCredentials(t *testing.T) {
	f := newPublicRuntimeFixture(t)
	target := createPublicTestQueue(t, f)
	admin, _, adminCtx := f.adminClient(t)
	createKey := func(roleID, keyID string, permission apiv1.AdminPermission) string {
		t.Helper()
		role, err := admin.UpsertRole(adminCtx, &apiv1.UpsertRoleRequest{ClusterUid: string(f.options.ClusterUID), RoleId: roleID, Grants: []*apiv1.RoleGrant{{
			Permission: permission, ResourceKind: apiv1.AdminResourceKind_ADMIN_RESOURCE_KIND_QUEUE, ResourceUid: target.GetQueueUid(),
		}}, ActionId: "route-auth-role-" + roleID, Reason: "测试目标权限不应额外要求 inspect"})
		if err != nil || role.GetResult().GetCode() != apiv1.AdminOperationCode_ADMIN_OPERATION_CODE_APPLIED {
			state := f.runtime.MetaStatus()
			t.Logf("角色写入只读诊断: ready=%t leader=%t fault=%v", state.Ready, state.Leader, state.Fault)
			for cause := error(state.Fault); cause != nil; cause = errors.Unwrap(cause) {
				t.Logf("Meta底层诊断: %T %v", cause, cause)
			}
			proof, readErr := f.runtime.ReadMeta(f.ctx, metastore.Query{Kind: metastore.QueryAction, ActionID: meta.ActionID("route-auth-role-" + roleID)})
			if readErr != nil {
				t.Logf("原Action查询失败: %v", readErr)
			} else if proof.Value.Action != nil {
				t.Logf("原Action: found=%t code=%v position=%v", proof.Value.Found, proof.Value.Action.FirstResult.Code, proof.Value.Action.FirstResult.AppliedPosition)
			} else {
				t.Logf("原Action: found=%t", proof.Value.Found)
			}
			t.Fatalf("创建最小权限角色失败: response=%+v err=%v", role, err)
		}
		credential, err := admin.CreateCredential(adminCtx, &apiv1.CreateCredentialRequest{ClusterUid: string(f.options.ClusterUID), KeyId: keyID, Principal: roleID,
			Roles: []string{roleID}, ActionId: "route-auth-key-" + roleID, Reason: "测试目标权限不应额外要求 inspect"})
		if err != nil || credential.GetResult().GetCode() != apiv1.AdminOperationCode_ADMIN_OPERATION_CODE_APPLIED || credential.GetApiKey() == "" {
			t.Fatalf("创建最小权限凭据失败: response=%+v err=%v", credential, err)
		}
		secret := credential.GetApiKey()
		for {
			if _, authErr := f.runtime.AuthenticateAPIKeyForUse(secret, meta.AuthorityData); authErr == nil {
				return secret
			}
			select {
			case <-f.ctx.Done():
				t.Fatalf("最小权限凭据未进入 authority snapshot: %v", f.ctx.Err())
			case <-time.After(20 * time.Millisecond):
			}
		}
	}
	publishKey := createKey("publish-only", "0123456789abcdef0123456789abcdef", apiv1.AdminPermission_ADMIN_PERMISSION_QUEUE_PUBLISH)
	consumeKey := createKey("consume-only", "1123456789abcdef0123456789abcdef", apiv1.AdminPermission_ADMIN_PERMISSION_QUEUE_CONSUME)
	publisher, _, publishCtx := f.clientClientForKey(t, publishKey)
	publishRequest := &apiv1.PublishRequest{Target: proto.Clone(&target).(*apiv1.QueueTarget), Envelope: &apiv1.MessageEnvelope{
		MessageId: "publish-only-visible", Body: []byte("authorized publish"), ProducedAt: time.Now().UTC().Format(time.RFC3339Nano),
	}}
	published, err := publisher.Publish(publishCtx, publishRequest)
	if err != nil || published.GetResult().GetCode() != apiv1.ResultCode_RESULT_CODE_APPLIED {
		logPublicPublishFailureStages(t, &f, publishKey, publishCtx, publishRequest, err)
		t.Fatalf("publish-only凭据未能执行Publish: response=%+v err=%v", published, err)
	}
	consumer, _, consumeCtx := f.clientClientForKey(t, consumeKey)
	claimed, err := consumer.Claim(consumeCtx, &apiv1.ClaimRequest{Target: proto.Clone(&target).(*apiv1.QueueTarget), MaxMessages: 1, MaxResponseBytes: 1 << 20})
	if err != nil || claimed == nil || len(claimed.GetDeliveries()) != 1 || claimed.GetResult() == nil || claimed.GetResult().GetCode() != apiv1.ResultCode_RESULT_CODE_APPLIED {
		t.Fatalf("consume-only凭据未能执行并读取一条Claim: response=%+v err=%v", claimed, err)
	}
	delivery := claimed.GetDeliveries()[0]
	if delivery.GetEnvelope().GetMessageId() != "publish-only-visible" || delivery.GetGeneration() != 0 || len(delivery.GetRawToken()) != 32 {
		t.Fatalf("consume-only凭据返回错误消息或初始租约身份: %+v", delivery)
	}
}

// logPublicPublishFailureStages 在失败时只做无副作用预检，定位认证、规范化或目标解析阶段；不重发 Publish。
func logPublicPublishFailureStages(t *testing.T, f *publicRuntimeFixture, apiKey string, ctx context.Context, request *apiv1.PublishRequest, publishErr error) {
	t.Helper()
	session, err := f.runtime.AuthenticateAPIKeyForUse(apiKey, meta.AuthorityData)
	if err != nil {
		t.Logf("Publish失败诊断: authenticate=failed (%T), publicCode=%s", err, status.Code(publishErr))
		return
	}
	normalized, err := apicontract.NormalizePublish(request, apicontract.DefaultMaxMessageBytes)
	if err != nil {
		t.Logf("Publish失败诊断: authenticate=ok normalize=failed (%T), publicCode=%s", err, status.Code(publishErr))
		return
	}
	target := normalized.Target()
	definition, scope, err := f.runtime.resolvePublicTarget(ctx, session, target, queue.CmdPublish)
	if err != nil {
		t.Logf("Publish失败诊断: authenticate=ok normalize=ok resolve=failed (%T), publicCode=%s", err, status.Code(publishErr))
		return
	}
	routeErr := validatePublicPublishRoute(definition, target, normalized.Envelope().Envelope())
	t.Logf("Publish失败诊断: authenticate=ok normalize=ok resolve=ok queue=%s partition=%s owner=%s routeErr=%v publicCode=%s; 未重发Publish", target.QueueUID, target.PartitionUID, scope.OwnerGroupUID, routeErr, status.Code(publishErr))
}

func TestPublicPublishRouteRejectsSingleAndMixedPartitionHashes(t *testing.T) {
	f := newPublicRuntimeFixture(t)
	target := createPublicTestQueuePartitions(t, f, 2)
	client, _, ctx := f.clientClient(t)
	findID := func(want uint32, prefix string) string {
		t.Helper()
		for i := 0; i < 10000; i++ {
			candidate := fmt.Sprintf("%s-%d", prefix, i)
			index, err := apicontract.PartitionIndex(candidate, "", 2)
			if err != nil {
				t.Fatal(err)
			}
			if index == want {
				return candidate
			}
		}
		t.Fatalf("未找到 index=%d 的测试路由", want)
		return ""
	}
	wrong, right := findID(1, "wrong"), findID(0, "right")
	_, err := client.Publish(ctx, &apiv1.PublishRequest{Target: proto.Clone(&target).(*apiv1.QueueTarget), Envelope: &apiv1.MessageEnvelope{MessageId: wrong, Body: []byte("wrong partition"), ProducedAt: time.Now().UTC().Format(time.RFC3339Nano)}})
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("单条错误 hash 路由应接纳前拒绝: code=%s err=%v", status.Code(err), err)
	}
	_, err = client.PublishBatch(ctx, &apiv1.PublishBatchRequest{Items: []*apiv1.PublishRequest{
		{Target: proto.Clone(&target).(*apiv1.QueueTarget), Envelope: &apiv1.MessageEnvelope{MessageId: right, Body: []byte("valid index"), ProducedAt: time.Now().UTC().Format(time.RFC3339Nano)}},
		{Target: proto.Clone(&target).(*apiv1.QueueTarget), Envelope: &apiv1.MessageEnvelope{MessageId: wrong, Body: []byte("wrong index"), ProducedAt: time.Now().UTC().Format(time.RFC3339Nano)}},
	}})
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("跨分区批次应整体接纳前拒绝: code=%s err=%v", status.Code(err), err)
	}
}

func TestPublicDescribeQueueReportsLocalReadyLeaderHint(t *testing.T) {
	f := newPublicRuntimeFixture(t)
	target := createPublicTestQueue(t, f)
	client, _, ctx := f.adminClient(t)
	response, err := client.DescribeQueue(ctx, &apiv1.DescribeQueueRequest{ClusterUid: string(f.options.ClusterUID), QueueUid: target.GetQueueUid()})
	if err != nil {
		t.Fatalf("TLS Admin.DescribeQueue 调用失败: %v", err)
	}
	if len(response.GetPartitions()) != 1 {
		t.Fatalf("DescribeQueue 分区数量错误: %+v", response.GetPartitions())
	}
	part := response.GetPartitions()[0]
	if part.GetPartitionUid() != target.GetPartitionUid() || part.GetPartitionIndex() != 0 || part.GetDesiredState() != "ACTIVE" {
		t.Fatalf("DescribeQueue 未返回目标的权威 active partition: %+v", part)
	}
	if part.GetObservation() == nil || part.GetObservation().GetConsistency() != apiv1.Consistency_CONSISTENCY_EVENTUAL || part.GetObservation().GetSourceNodeUid() != string(f.options.NodeUID) || part.GetObservation().GetOwnerGroupUid() == "" || part.GetObservation().GetObservedTerm() == 0 || part.GetObservation().GetAppliedIndex() == 0 || part.GetObservation().GetReadIndex() != 0 {
		t.Fatalf("本机 actual observation 未标记为有界 EVENTUAL Raft 快照: %+v", part.GetObservation())
	}
	clientURL, parseErr := url.Parse(f.runtime.PublicEndpoints().Client)
	if parseErr != nil || part.GetLeaderHint() == nil || part.GetLeaderHint().GetNodeUid() != string(f.options.NodeUID) || part.GetLeaderHint().GetClientEndpoint() != clientURL.Host || part.GetLeaderHint().GetObservedTerm() != part.GetObservation().GetObservedTerm() {
		t.Fatalf("本机 Ready voter 是 leader，却未返回可验证路由 hint: %+v", part.GetLeaderHint())
	}
}

func TestPublicClientTLSRejectsOldClusterUIDWithoutQueueSideEffect(t *testing.T) {
	f := newPublicRuntimeFixture(t)
	target := createPublicTestQueue(t, f)
	group := f.runtime.groupForQueuePart(queue.QueueUID(target.GetQueueUid()), queue.PartitionUID(target.GetPartitionUid()))
	if group == nil {
		t.Fatal("缺少已就绪的真实分区")
	}
	before := group.runner.Status().Available
	target.ClusterUid = "old-cluster"
	client, _, ctx := f.clientClient(t)
	_, err := client.Publish(ctx, &apiv1.PublishRequest{
		Target:   &target,
		Envelope: &apiv1.MessageEnvelope{MessageId: "stale-target", Body: []byte("payload"), ProducedAt: time.Now().UTC().Format(time.RFC3339Nano)},
	})
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("旧 Cluster UID 未在提交前拒绝: err=%v", err)
	}
	if group.runner.Status().Available != before {
		t.Fatal("拒绝旧 Cluster UID 后的任务计数发生变化")
	}
}

func TestPublicClientTLSExercisesAllTenTypedRPCs(t *testing.T) {
	f := newPublicRuntimeFixture(t)
	target := createPublicTestQueue(t, f)
	client, _, ctx := f.clientClient(t)
	targetForCall := func() *apiv1.QueueTarget { return proto.Clone(&target).(*apiv1.QueueTarget) }
	envelope := func(id string) *apiv1.MessageEnvelope {
		return &apiv1.MessageEnvelope{MessageId: id, Body: []byte("public-sdk-" + id), ProducedAt: time.Now().UTC().Format(time.RFC3339Nano)}
	}
	assertApplied := func(where string, result *apiv1.OperationResult) {
		t.Helper()
		if result == nil || result.GetCode() != apiv1.ResultCode_RESULT_CODE_APPLIED || result.GetEntryId() == nil || result.GetAppliedPosition() == nil || result.GetAppliedPosition().GetIndex() == 0 {
			t.Fatalf("%s 未返回带真实 EntryID/position 的 APPLIED: %+v", where, result)
		}
	}
	first, err := client.Publish(ctx, &apiv1.PublishRequest{Target: targetForCall(), Envelope: envelope("single")})
	if err != nil {
		t.Fatalf("Client.Publish 失败: %v", err)
	}
	assertApplied("Publish", first.GetResult())
	batch, err := client.PublishBatch(ctx, &apiv1.PublishBatchRequest{Items: []*apiv1.PublishRequest{
		{Target: targetForCall(), Envelope: envelope("batch-a")},
		{Target: targetForCall(), Envelope: envelope("batch-b")},
	}})
	if err != nil || len(batch.GetResults()) != 2 {
		t.Fatalf("Client.PublishBatch 失败: response=%+v err=%v", batch, err)
	}
	for _, result := range batch.GetResults() {
		assertApplied("PublishBatch", result)
	}
	claim, err := client.Claim(ctx, &apiv1.ClaimRequest{Target: targetForCall(), MaxMessages: 8, MaxResponseBytes: 1 << 20})
	if err != nil || len(claim.GetDeliveries()) != 3 {
		t.Fatalf("Client.Claim 未返回三条已发布消息: response=%+v err=%v", claim, err)
	}
	deliveries := make(map[string]*apiv1.Delivery, len(claim.GetDeliveries()))
	for _, delivery := range claim.GetDeliveries() {
		if delivery.GetGeneration() != 0 || len(delivery.GetRawToken()) != 32 || delivery.GetEntryId() == nil || delivery.GetEntryId().GetPosition() == nil || delivery.GetEntryId().GetPosition().GetIndex() == 0 {
			t.Fatalf("Claim 未保留初始 generation=0、真实 position 与一次性 token: %+v", delivery)
		}
		deliveries[delivery.GetEnvelope().GetMessageId()] = delivery
	}
	d0, d1, d2 := deliveries["single"], deliveries["batch-a"], deliveries["batch-b"]
	if d0 == nil || d1 == nil || d2 == nil {
		t.Fatalf("Claim 丢失真实消息: keys=%v", deliveries)
	}
	deliveryStatus, err := client.GetDeliveryStatus(ctx, &apiv1.GetDeliveryStatusRequest{Target: targetForCall(), EntryId: d0.GetEntryId(), Generation: d0.GetGeneration(), RawToken: d0.GetRawToken()})
	if err != nil || deliveryStatus.GetState() != apiv1.DeliveryState_DELIVERY_STATE_ACTIVE {
		t.Fatalf("Client.GetDeliveryStatus 未报告活动租约: response=%+v err=%v", deliveryStatus, err)
	}
	renewed, err := client.Renew(ctx, &apiv1.RenewRequest{Target: targetForCall(), EntryId: d0.GetEntryId(), Generation: d0.GetGeneration(), RawToken: d0.GetRawToken(), ExpectedRevision: d0.GetLeaseRevision()})
	if err != nil || renewed.GetResult().GetCode() != apiv1.ResultCode_RESULT_CODE_APPLIED || renewed.GetResult().GetLeaseRevision() != d0.GetLeaseRevision()+1 {
		t.Fatalf("Client.Renew 未推进真实 lease revision: response=%+v err=%v", renewed, err)
	}
	acked, err := client.ACK(ctx, &apiv1.ACKRequest{Target: targetForCall(), EntryId: d0.GetEntryId(), Generation: d0.GetGeneration(), RawToken: d0.GetRawToken()})
	if err != nil || acked.GetResult().GetCode() != apiv1.ResultCode_RESULT_CODE_APPLIED {
		t.Fatalf("Client.ACK 失败: response=%+v err=%v", acked, err)
	}
	ackBatch, err := client.AckBatch(ctx, &apiv1.ACKBatchRequest{Items: []*apiv1.ACKRequest{
		{Target: targetForCall(), EntryId: d1.GetEntryId(), Generation: d1.GetGeneration(), RawToken: d1.GetRawToken()},
		{Target: targetForCall(), EntryId: d2.GetEntryId(), Generation: d2.GetGeneration(), RawToken: d2.GetRawToken()},
	}})
	if err != nil || len(ackBatch.GetResults()) != 2 {
		t.Fatalf("Client.AckBatch 失败: response=%+v err=%v", ackBatch, err)
	}
	for _, result := range ackBatch.GetResults() {
		if result.GetCode() != apiv1.ResultCode_RESULT_CODE_APPLIED {
			t.Fatalf("AckBatch 未应用: %+v", ackBatch)
		}
	}
	if _, err := client.PublishBatch(ctx, &apiv1.PublishBatchRequest{Items: []*apiv1.PublishRequest{
		{Target: targetForCall(), Envelope: envelope("renew-a")}, {Target: targetForCall(), Envelope: envelope("renew-b")},
	}}); err != nil {
		t.Fatalf("准备 RenewBatch 消息失败: %v", err)
	}
	secondClaim, err := client.Claim(ctx, &apiv1.ClaimRequest{Target: targetForCall(), MaxMessages: 8, MaxResponseBytes: 1 << 20})
	if err != nil || len(secondClaim.GetDeliveries()) != 2 {
		t.Fatalf("第二次 Client.Claim 失败: response=%+v err=%v", secondClaim, err)
	}
	second := secondClaim.GetDeliveries()
	renewBatch, err := client.RenewBatch(ctx, &apiv1.RenewBatchRequest{Items: []*apiv1.RenewRequest{
		{Target: targetForCall(), EntryId: second[0].GetEntryId(), Generation: second[0].GetGeneration(), RawToken: second[0].GetRawToken(), ExpectedRevision: second[0].GetLeaseRevision()},
		{Target: targetForCall(), EntryId: second[1].GetEntryId(), Generation: second[1].GetGeneration(), RawToken: second[1].GetRawToken(), ExpectedRevision: second[1].GetLeaseRevision()},
	}})
	if err != nil || len(renewBatch.GetResults()) != 2 {
		t.Fatalf("Client.RenewBatch 失败: response=%+v err=%v", renewBatch, err)
	}
	for _, result := range renewBatch.GetResults() {
		if result.GetCode() != apiv1.ResultCode_RESULT_CODE_APPLIED {
			t.Fatalf("RenewBatch 未应用: %+v", renewBatch)
		}
	}
	nackBatch, err := client.NackBatch(ctx, &apiv1.NACKBatchRequest{Items: []*apiv1.NACKRequest{
		{Target: targetForCall(), EntryId: second[0].GetEntryId(), Generation: second[0].GetGeneration(), RawToken: second[0].GetRawToken(), ExpectedRevision: renewBatch.GetResults()[0].GetLeaseRevision(), Disposition: apiv1.Disposition_DISPOSITION_PERMANENT, Reason: "public batch test"},
		{Target: targetForCall(), EntryId: second[1].GetEntryId(), Generation: second[1].GetGeneration(), RawToken: second[1].GetRawToken(), ExpectedRevision: renewBatch.GetResults()[1].GetLeaseRevision(), Disposition: apiv1.Disposition_DISPOSITION_PERMANENT, Reason: "public batch test"},
	}})
	if err != nil || len(nackBatch.GetResults()) != 2 {
		t.Fatalf("Client.NackBatch 失败: response=%+v err=%v", nackBatch, err)
	}
	for _, result := range nackBatch.GetResults() {
		if result.GetCode() != apiv1.ResultCode_RESULT_CODE_APPLIED {
			t.Fatalf("NackBatch 未应用: %+v", nackBatch)
		}
	}
	if _, err := client.Publish(ctx, &apiv1.PublishRequest{Target: targetForCall(), Envelope: envelope("nack-single")}); err != nil {
		t.Fatalf("准备单项 NACK 消息失败: %v", err)
	}
	thirdClaim, err := client.Claim(ctx, &apiv1.ClaimRequest{Target: targetForCall(), MaxMessages: 1, MaxResponseBytes: 1 << 20})
	if err != nil || len(thirdClaim.GetDeliveries()) != 1 {
		t.Fatalf("准备单项 NACK 的 Claim 失败: response=%+v err=%v", thirdClaim, err)
	}
	d3 := thirdClaim.GetDeliveries()[0]
	nacked, err := client.NACK(ctx, &apiv1.NACKRequest{Target: targetForCall(), EntryId: d3.GetEntryId(), Generation: d3.GetGeneration(), RawToken: d3.GetRawToken(), ExpectedRevision: d3.GetLeaseRevision(), Disposition: apiv1.Disposition_DISPOSITION_RETRYABLE, Reason: "public retry test"})
	if err != nil || nacked.GetResult().GetCode() != apiv1.ResultCode_RESULT_CODE_APPLIED {
		t.Fatalf("Client.NACK 失败: response=%+v err=%v", nacked, err)
	}
}
