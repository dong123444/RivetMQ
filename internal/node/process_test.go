package node

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os/exec"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dong123444/RivetMQ/internal/logcodec"
	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/metaraft"
	"github.com/dong123444/RivetMQ/internal/metastore"
	"github.com/dong123444/RivetMQ/internal/partition"
	"github.com/dong123444/RivetMQ/internal/queue"
	"github.com/dong123444/RivetMQ/internal/raftplane"
)

// TestRuntimeThreeProcessesMetaQuorumAndMTLS以独立生产Runtime子进程证明节点间Raft和认证链路。
func TestRuntimeThreeProcessesMetaQuorumAndMTLS(t *testing.T) {
	cluster := startThreeProcessCluster(t)
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()

	seenPID := map[int]bool{}
	seenDir := map[string]bool{}
	for i, process := range cluster.nodes {
		if seenPID[process.pid()] {
			t.Fatalf("多个Runtime复用了同一PID: %d", process.pid())
		}
		seenPID[process.pid()] = true
		dataDir := cluster.network.startJSON(i).DataDir
		if seenDir[dataDir] {
			t.Fatalf("多个Runtime复用了数据根目录: %s", dataDir)
		}
		seenDir[dataDir] = true
		t.Logf("真实节点=%d pid=%d root=%s listen=%s endpoint=%s", i, process.pid(), dataDir, cluster.network.listen[i], cluster.network.peers[i].Endpoint)
		for j := range cluster.nodes {
			if i != j {
				cluster.network.verifyTLS13(t, i, j)
			}
		}
	}

	leader, statuses := cluster.waitMetaReady(t, ctx)
	if !statuses[leader].Leader || statuses[leader].LeaderID == 0 || statuses[leader].RunID == ([16]byte{}) {
		t.Fatalf("Meta leader状态未包含真实run身份: %+v", statuses[leader])
	}
	if statuses[leader].AppliedIndex == 0 || statuses[leader].CommitIndex < statuses[leader].AppliedIndex {
		t.Fatalf("三进程Meta未实际提交并应用Genesis: %+v", statuses[leader])
	}

	// 登记隔离于固定成员表的JOINING记录，再线性读取确认实际复制结果。
	key := processMembershipKey(t, ctx, cluster.nodes[leader])
	command := meta.Command{
		Kind: meta.CmdEnrollDataNode, ClusterUID: meta.ClusterUID("m2c-process-cluster"), MetaGroupUID: meta.MetaGroupUID("m2c-process-meta"),
		Admin:          &meta.AdminContext{ActionID: "process-register-observed", Principal: "process-test", Reason: "验证真实三进程Meta复制"},
		EnrollDataNode: &meta.EnrollDataNodeInput{NodeUID: "m2c-observed-joining-node", Endpoints: meta.EndpointSet{Raft: "127.0.0.1:6553"}, Binding: meta.CertificateBinding{SAN: "127.0.0.1", Fingerprint: [32]byte{1}}},
	}
	response, err := cluster.nodes[leader].request(ctx, processHelperMessage{Op: "meta-propose", MetaCommand: &command, APIKey: key})
	if err != nil {
		t.Fatalf("登记JOINING节点失败: %v", err)
	}
	var result meta.Result
	if err := json.Unmarshal(response.Value, &result); err != nil || result.Code != meta.CodeApplied {
		t.Fatalf("登记命令未实际APPLIED: result=%+v err=%v", result, err)
	}
	read, err := cluster.nodes[leader].request(ctx, processHelperMessage{Op: "meta-read", Query: &metastore.Query{Kind: metastore.QueryNode, NodeUID: "m2c-observed-joining-node"}})
	if err != nil {
		t.Fatalf("线性读取刚提交的Node失败: %v", err)
	}
	var proof struct {
		Value metastore.ReadValue
	}
	if err := json.Unmarshal(read.Value, &proof); err != nil || !proof.Value.Found || proof.Value.Node == nil || proof.Value.Node.State != meta.NodeJoining {
		t.Fatalf("三进程线性读取未观察到实际JOINING节点: value=%+v err=%v", proof.Value, err)
	}
}

func processMembershipKey(t *testing.T, ctx context.Context, process *processNode) string {
	t.Helper()
	resource := meta.Resource{Kind: meta.ResourceCluster, ClusterUID: "m2c-process-cluster"}
	return bootstrapProcessAuthority(t, ctx, process, meta.RoleRecord{ID: "process-membership", Revision: 1, Grants: []meta.Grant{
		{Permission: meta.PermissionClusterMembership, Resource: resource},
		{Permission: meta.PermissionCredentialManage, Resource: resource},
	}})
}

// TestRuntimeMetaQuorumEnrollsPeersWhileFirstVoterIsUnavailable验证首个固定Meta voter不可达时，多数派仍能登记并激活可达节点。
func TestRuntimeMetaQuorumEnrollsPeersWhileFirstVoterIsUnavailable(t *testing.T) {
	network := newProcessNetwork(t, 3)
	// MetaPeers按索引顺序构造；保留A的固定身份与voter数量，仅暂时阻断其网络代理。
	network.proxies[0].setBlocked(true)
	nodes := make([]*processNode, 3)
	nodes[1] = startProcessNode(t, network.startJSON(1))
	nodes[2] = startProcessNode(t, network.startJSON(2))
	initialPIDs := []int{nodes[1].pid(), nodes[2].pid()}
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()

	// 只通过真实Meta线性读取判断Node ACTIVE；Meta Ready本身不代表节点已激活。
	deadline := time.Now().Add(20 * time.Second)
	var unavailableStates [3]string
	activeDuringIsolation := false
	for time.Now().Before(deadline) {
		leader := -1
		for _, index := range []int{1, 2} {
			requestCtx, requestCancel := context.WithTimeout(ctx, time.Second)
			status, err := nodes[index].request(requestCtx, processHelperMessage{Op: "status"})
			requestCancel()
			if err == nil && status.MetaStatus != nil && status.MetaStatus.Ready && status.MetaStatus.Enabled && status.MetaStatus.Leader && status.MetaStatus.Fault == nil {
				leader = index
				break
			}
		}
		if leader >= 0 {
			statusCtx, statusCancel := context.WithTimeout(ctx, time.Second)
			statusResponse, statusErr := nodes[leader].request(statusCtx, processHelperMessage{Op: "status"})
			statusCancel()
			if statusErr != nil || statusResponse.MetaStatus == nil {
				t.Fatalf("A隔离期间无法读取真实Meta ConfState: status=%+v err=%v", statusResponse.MetaStatus, statusErr)
			}
			conf := statusResponse.MetaStatus.ConfState
			if len(conf.Voters) != 3 || conf.Voters[0] != 1 || conf.Voters[1] != 2 || conf.Voters[2] != 3 || len(conf.Learners) != 0 || len(conf.VotersOutgoing) != 0 || len(conf.LearnersNext) != 0 || conf.AutoLeave {
				t.Fatalf("A隔离期间Meta ConfState不再是固定三voter且无learner/joint状态: %+v", conf)
			}
			for i := range nodes {
				query := metastore.Query{Kind: metastore.QueryNode, NodeUID: meta.NodeUID(network.peers[i].NodeUID)}
				requestCtx, requestCancel := context.WithTimeout(ctx, 2*time.Second)
				response, err := nodes[leader].request(requestCtx, processHelperMessage{Op: "meta-read", Query: &query})
				requestCancel()
				if err != nil {
					unavailableStates[i] = "linear-read-error=" + err.Error()
					continue
				}
				var proof metaraft.ReadProof
				if err := json.Unmarshal(response.Value, &proof); err != nil {
					unavailableStates[i] = "decode-error=" + err.Error()
					continue
				}
				if !proof.Value.Found || proof.Value.Node == nil {
					unavailableStates[i] = "missing"
					continue
				}
				unavailableStates[i] = string(proof.Value.Node.State)
			}
			if unavailableStates[0] == string(meta.NodeJoining) && unavailableStates[1] == string(meta.NodeActive) && unavailableStates[2] == string(meta.NodeActive) {
				activeDuringIsolation = true
				break
			}
		}
		select {
		case <-ctx.Done():
			t.Fatalf("Meta quorum启动超出测试总时限，A隔离期间状态=%v: %v", unavailableStates, ctx.Err())
		case <-time.After(200 * time.Millisecond):
		}
	}

	if nodes[1].pid() != initialPIDs[0] || nodes[2].pid() != initialPIDs[1] {
		t.Fatalf("A恢复前B/C进程PID发生变化: initial=%v current=[%d %d]", initialPIDs, nodes[1].pid(), nodes[2].pid())
	}

	// 恢复A网络并启动其Runtime，确认同一组三个固定voter最终都能激活。
	network.proxies[0].setBlocked(false)
	nodes[0] = startProcessNode(t, network.startJSON(0))
	cluster := &processCluster{network: network, nodes: nodes}
	leader, statuses := cluster.waitMetaReady(t, ctx)
	for i, status := range statuses {
		if !status.Ready || !status.Enabled || status.Fault != nil {
			t.Fatalf("A恢复后Meta节点未Ready: node=%d pid=%d status=%+v", i, nodes[i].pid(), status)
		}
	}
	cluster.waitNodesActive(t, ctx, leader)

	if !activeDuringIsolation {
		t.Fatalf("A不可达期间B/C未同时通过Meta线性读取观察为ACTIVE（A应保持JOINING）；最终恢复后全员已ACTIVE。隔离阶段最后观察状态=%v，B/C初始PID=%v", unavailableStates, initialPIDs)
	}
}

// TestRuntimeInitialCatalogIncludesAbsentVoter验证Genesis目录包含启动时缺席的固定Meta voter。
func TestRuntimeInitialCatalogIncludesAbsentVoter(t *testing.T) {
	network := newProcessNetwork(t, 3)
	nodes := make([]*processNode, 3)
	nodes[1] = startProcessNode(t, network.startJSON(1))
	nodes[2] = startProcessNode(t, network.startJSON(2))
	cluster := &processCluster{network: network, nodes: nodes}
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()

	// 等待真实B/C Meta多数派和各自ACTIVE NodeRecord；Ready本身不表示服务已激活。
	leader := waitProcessMetaLeaderAmongBC(t, ctx, cluster)
	activeUntil := time.Now().Add(20 * time.Second)
	bcActive := false
	for time.Now().Before(activeUntil) {
		bcActive = true
		for _, index := range []int{1, 2} {
			query := metastore.Query{Kind: metastore.QueryNode, NodeUID: meta.NodeUID(network.peers[index].NodeUID)}
			proof := cluster.readMeta(t, ctx, leader, query)
			if !proof.Value.Found || proof.Value.Node == nil || proof.Value.Node.State != meta.NodeActive {
				bcActive = false
				break
			}
		}
		if bcActive {
			break
		}
		time.Sleep(100 * time.Millisecond)
		leader = waitProcessMetaLeaderAmongBC(t, ctx, cluster)
	}
	if !bcActive {
		t.Fatalf("A缺席时B/C未通过Meta线性读取均为ACTIVE")
	}
	genesisCurrent := cluster.readMeta(t, ctx, leader, metastore.Query{Kind: metastore.QueryControlCatalog})
	if !genesisCurrent.Value.Found || genesisCurrent.Value.Catalog == nil || genesisCurrent.Value.Catalog.State.Revision <= 1 || len(genesisCurrent.Value.Catalog.Nodes) != 3 {
		t.Fatalf("A缺席时Genesis当前目录应包含三节点: found=%v catalog=%+v", genesisCurrent.Value.Found, genesisCurrent.Value.Catalog)
	}
	var absentCurrentA *meta.CatalogNode
	for i := range genesisCurrent.Value.Catalog.Nodes {
		if genesisCurrent.Value.Catalog.Nodes[i].Node.UID == meta.NodeUID(network.peers[0].NodeUID) {
			absentCurrentA = &genesisCurrent.Value.Catalog.Nodes[i]
			break
		}
	}
	if absentCurrentA == nil || absentCurrentA.Node.State != meta.NodeJoining || absentCurrentA.Attributes.NodeRevision != absentCurrentA.Node.Revision {
		t.Fatalf("A缺席时当前目录未将A记录为JOINING: %+v", absentCurrentA)
	}
	// 用另一健康成员的真实TLS身份检查完整目录可经过只读控制通道读取。
	follower := 1
	if leader == follower {
		follower = 2
	}
	opts, err := network.startJSON(follower).options()
	if err != nil {
		t.Fatal(err)
	}
	client, err := raftplane.NewClient(opts.RaftIdentity(), opts.Limits)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		closeCtx, closeCancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer closeCancel()
		if err := client.Close(closeCtx); err != nil {
			t.Errorf("关闭目录查询客户端失败: %v", err)
		}
	})
	status, err := nodes[follower].request(ctx, processHelperMessage{Op: "status"})
	if err != nil || status.MetaStatus == nil {
		t.Fatalf("获取目录查询发送者状态失败: %v", err)
	}
	nonce := randomNonce()
	header := raftplane.Header{Scope: raftplane.GroupScope{Kind: "META", ClusterUID: string(opts.ClusterUID), MetaGroupUID: string(opts.MetaGroupUID)},
		FromNode: network.peers[follower].NodeUID, ToNode: network.peers[leader].NodeUID, From: uint64(follower + 1), To: uint64(leader + 1),
		BootID: nodes[follower].bootID, RunID: status.MetaStatus.RunID, Epoch: status.MetaStatus.Epoch, Nonce: nonce, MetaBootstrapDigest: opts.metaBootstrapDigest()}
	query := metastore.Query{Kind: metastore.QueryInitialCatalog}
	remote, err := client.Control(ctx, header, raftplane.ControlRequest{Kind: raftplane.ControlMetaQuery, Nonce: nonce, Query: &query})
	if err != nil || remote.Proof == nil || !remote.Proof.Value.Found || !reflect.DeepEqual(remote.Proof.Value.InitialCatalog, opts.initialCatalog()) {
		t.Fatalf("真实TLS只读目录查询失败或目录不完整: proof=%+v err=%v", remote.Proof, err)
	}

	// 将未知目录查询按协议名发出，避免当前实现缺少目录类型时把RED变成编译失败。
	response, readErr := nodes[leader].request(ctx, processHelperMessage{Op: "meta-read", Query: &metastore.Query{Kind: metastore.QueryKind("INITIAL_CATALOG")}})
	type catalogMember struct {
		NodeUID     meta.NodeUID  `json:"NodeUID"`
		ReplicaID   uint64        `json:"ReplicaID"`
		Endpoint    string        `json:"Endpoint"`
		SAN         string        `json:"SAN"`
		Fingerprint [32]byte      `json:"Fingerprint"`
		FaultDomain string        `json:"FaultDomain"`
		Roles       meta.NodeRole `json:"Roles"`
	}
	var proof struct {
		Value struct {
			Found          bool `json:"Found"`
			InitialCatalog *struct {
				Members []catalogMember `json:"Members"`
			} `json:"InitialCatalog"`
		} `json:"Value"`
	}
	var catalogErr error
	if readErr != nil {
		catalogErr = readErr
	} else if err := json.Unmarshal(response.Value, &proof); err != nil {
		catalogErr = err
	}
	var absentMessage string
	if catalogErr != nil {
		absentMessage = "目录线性读取错误: " + catalogErr.Error()
	} else if !proof.Value.Found || proof.Value.InitialCatalog == nil {
		absentMessage = "Genesis初始目录缺失"
	} else {
		catalog := proof.Value.InitialCatalog
		if len(catalog.Members) != 3 {
			absentMessage = "初始目录成员数错误"
		} else {
			for i, member := range catalog.Members {
				peer := network.peers[i]
				if member.NodeUID != meta.NodeUID(peer.NodeUID) || member.ReplicaID != uint64(i+1) || member.Endpoint != peer.Endpoint || member.SAN != peer.SAN || member.Fingerprint != peer.Fingerprint || member.FaultDomain != peer.FaultDomain || member.Roles != meta.NodeRoleController|meta.NodeRoleData {
					absentMessage = fmt.Sprintf("初始目录成员%d身份与network配置不一致", i)
				}
			}
		}
	}
	nodeResponse, nodeReadErr := nodes[leader].request(ctx, processHelperMessage{Op: "meta-read", Query: &metastore.Query{Kind: metastore.QueryNode, NodeUID: meta.NodeUID(network.peers[0].NodeUID)}})
	var joiningProof metaraft.ReadProof
	if nodeReadErr != nil {
		absentMessage += "; A节点线性读取错误: " + nodeReadErr.Error()
	} else if err := json.Unmarshal(nodeResponse.Value, &joiningProof); err != nil {
		absentMessage += "; A节点线性读取解码错误: " + err.Error()
	} else if !joiningProof.Value.Found || joiningProof.Value.Node == nil || joiningProof.Value.Node.State != meta.NodeJoining || joiningProof.Value.Node.Revision != 1 || joiningProof.Value.Node.Endpoints.Raft != network.peers[0].Endpoint || joiningProof.Value.Node.Binding.SAN != network.peers[0].SAN || joiningProof.Value.Node.Binding.Fingerprint != network.peers[0].Fingerprint {
		absentMessage += fmt.Sprintf("; A的JOINING节点记录不匹配: %+v", joiningProof.Value.Node)
	}

	// 无论缺席读取断言如何，先启动A并确认三节点恢复，之后才报告RED。
	initialBCPIDs := [2]int{nodes[1].pid(), nodes[2].pid()}
	nodes[0] = startProcessNode(t, network.startJSON(0))
	leader, statuses := cluster.waitMetaReady(t, ctx)
	for i, status := range statuses {
		if !status.Ready || status.Fault != nil {
			t.Fatalf("启动A后Meta节点未Ready: node=%d status=%+v", i, status)
		}
	}
	cluster.waitNodesActive(t, ctx, leader)
	activeCurrent := cluster.readMeta(t, ctx, leader, metastore.Query{Kind: metastore.QueryControlCatalog})
	if !activeCurrent.Value.Found || activeCurrent.Value.Catalog == nil || activeCurrent.Value.Catalog.State.Revision <= genesisCurrent.Value.Catalog.State.Revision ||
		activeCurrent.Value.Catalog.State.ContentDigest == genesisCurrent.Value.Catalog.State.ContentDigest || len(activeCurrent.Value.Catalog.Nodes) != 3 {
		t.Fatalf("A返场激活后当前目录状态未推进: before=%+v after=%+v", genesisCurrent.Value.Catalog.State, activeCurrent.Value.Catalog)
	}
	var activeCurrentA *meta.CatalogNode
	for i := range activeCurrent.Value.Catalog.Nodes {
		if activeCurrent.Value.Catalog.Nodes[i].Node.UID == meta.NodeUID(network.peers[0].NodeUID) {
			activeCurrentA = &activeCurrent.Value.Catalog.Nodes[i]
			break
		}
	}
	if activeCurrentA == nil || activeCurrentA.Node.State != meta.NodeActive || activeCurrentA.Attributes.NodeRevision != activeCurrentA.Node.Revision {
		t.Fatalf("A返场后当前目录未同步ACTIVE节点与属性revision: %+v", activeCurrentA)
	}
	if catalogErr == nil && proof.Value.Found && proof.Value.InitialCatalog != nil {
		afterResponse, err := nodes[leader].request(ctx, processHelperMessage{Op: "meta-read", Query: &metastore.Query{Kind: metastore.QueryKind("INITIAL_CATALOG")}})
		var after struct {
			Value struct {
				Found          bool `json:"Found"`
				InitialCatalog *struct {
					Members []catalogMember `json:"Members"`
				} `json:"InitialCatalog"`
			} `json:"Value"`
		}
		if err != nil {
			absentMessage += "; A恢复后目录线性读取错误: " + err.Error()
		} else if err := json.Unmarshal(afterResponse.Value, &after); err != nil {
			absentMessage += "; A恢复后目录解码错误: " + err.Error()
		} else if !after.Value.Found || after.Value.InitialCatalog == nil || !reflect.DeepEqual(proof.Value.InitialCatalog, after.Value.InitialCatalog) {
			absentMessage += "; A激活后不可变初始目录发生变化"
		}
	}
	if nodes[1].pid() != initialBCPIDs[0] || nodes[2].pid() != initialBCPIDs[1] {
		t.Fatalf("启动A期间B/C被重启: initial=%v current=[%d %d]", initialBCPIDs, nodes[1].pid(), nodes[2].pid())
	}
	if absentMessage != "" {
		t.Fatalf("A缺席时预期仍在线性目录中以JOINING存在: %s", absentMessage)
	}
}

// TestRuntimeRejectsMismatchedMetaBootstrap验证真实Runtime拒绝初始Meta清单不一致的节点，并允许其用同一数据目录恢复。
func TestRuntimeRejectsMismatchedMetaBootstrap(t *testing.T) {
	network := newProcessNetwork(t, 3)
	nodes := make([]*processNode, 3)
	nodes[1] = startProcessNode(t, network.startJSON(1))
	nodes[2] = startProcessNode(t, network.startJSON(2))
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()

	// 等待B/C通过真实状态接口形成可用Meta多数派并激活；A保持缺席。
	leader := waitProcessMetaLeaderAmongBC(t, ctx, &processCluster{network: network, nodes: nodes})
	initialPIDs := [2]int{nodes[1].pid(), nodes[2].pid()}
	activeUntil := time.Now().Add(20 * time.Second)
	bcActive := false
	for time.Now().Before(activeUntil) {
		proofs := [2]metaraft.ReadProof{}
		readOK := true
		for offset, index := range []int{1, 2} {
			query := metastore.Query{Kind: metastore.QueryNode, NodeUID: meta.NodeUID(network.peers[index].NodeUID)}
			response, err := nodes[leader].request(ctx, processHelperMessage{Op: "meta-read", Query: &query})
			if err != nil || json.Unmarshal(response.Value, &proofs[offset]) != nil {
				readOK = false
				break
			}
		}
		if readOK && proofs[0].Value.Found && proofs[0].Value.Node != nil && proofs[0].Value.Node.State == meta.NodeActive && proofs[1].Value.Found && proofs[1].Value.Node != nil && proofs[1].Value.Node.State == meta.NodeActive {
			bcActive = true
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	if !bcActive {
		t.Fatalf("A缺席时B/C未通过Meta线性读取均为ACTIVE: leader=%d", leader)
	}

	start := network.startJSON(0)
	start.Peers[0].FaultDomain = "mismatched-development-domain"
	// 启动清单随节点状态持久绑定，错配进程使用独立目录，正确实例保留原配置路径。
	start.DataDir = shortNodeRoot(t)
	if start.Peers[0].Fingerprint != network.startJSON(0).Peers[0].Fingerprint || start.Peers[0].Endpoint != network.startJSON(0).Peers[0].Endpoint || len(start.MetaPeers) != len(network.startJSON(0).MetaPeers) {
		t.Fatal("错配夹具意外改变TLS身份、地址或MetaPeers")
	}
	nodes[0] = startProcessNode(t, start)

	var mismatches []string
	probe, probeErr := nodes[leader].request(ctx, processHelperMessage{Op: "init-probe", CommandLine: network.peers[0].NodeUID})
	if probeErr == nil || probe.Error == "" {
		mismatches = append(mismatches, fmt.Sprintf("INIT_PROBE未因清单错配被拒绝: response=%+v err=%v", probe, probeErr))
	}

	// 持续等待完整观察窗口，并用BC的线性读确认A从未被登记为ACTIVE。
	observeUntil := time.Now().Add(3 * time.Second)
	readyOrLeaderObserved := false
	activeObserved := false
	for time.Now().Before(observeUntil) {
		statusCtx, statusCancel := context.WithTimeout(ctx, time.Second)
		status, err := nodes[0].request(statusCtx, processHelperMessage{Op: "status"})
		statusCancel()
		if err != nil || status.MetaStatus == nil {
			mismatches = append(mismatches, fmt.Sprintf("错配A状态不可读: status=%+v err=%v", status.MetaStatus, err))
			break
		}
		if (status.MetaStatus.Ready || status.MetaStatus.Leader) && !readyOrLeaderObserved {
			mismatches = append(mismatches, fmt.Sprintf("错配A曾报告Ready/Leader: %+v", *status.MetaStatus))
			readyOrLeaderObserved = true
		}
		leader = waitProcessMetaLeaderAmongBC(t, ctx, &processCluster{network: network, nodes: nodes})
		query := metastore.Query{Kind: metastore.QueryNode, NodeUID: meta.NodeUID(network.peers[0].NodeUID)}
		response, err := nodes[leader].request(ctx, processHelperMessage{Op: "meta-read", Query: &query})
		if err != nil {
			mismatches = append(mismatches, fmt.Sprintf("错配期间BC线性读取A失败: %v", err))
			time.Sleep(100 * time.Millisecond)
			continue
		}
		var proof metaraft.ReadProof
		if err := json.Unmarshal(response.Value, &proof); err != nil {
			mismatches = append(mismatches, fmt.Sprintf("错配期间解析A线性读取失败: %v", err))
			time.Sleep(100 * time.Millisecond)
			continue
		}
		if proof.Value.Found && proof.Value.Node != nil && proof.Value.Node.State == meta.NodeActive && !activeObserved {
			mismatches = append(mismatches, "错配A被BC线性读取为ACTIVE")
			activeObserved = true
		}
		time.Sleep(100 * time.Millisecond)
	}

	// 主动停止错配进程；只接受Kill造成的exec.ExitError，不改共享等待helper语义。
	nodes[0].kill()
	if err := nodes[0].waitForExit(ctx); err != nil {
		var exitErr *exec.ExitError
		if !errors.As(err, &exitErr) {
			mismatches = append(mismatches, fmt.Sprintf("主动kill错配A后等待退出失败: %v", err))
		}
	}
	nodes[0] = startProcessNode(t, network.startJSON(0))
	cluster := &processCluster{network: network, nodes: nodes}
	statuses := make([]metaraft.Status, 3)
	var recoveredLeader int
	readyUntil := time.Now().Add(30 * time.Second)
	for time.Now().Before(readyUntil) {
		allReady, leaders := true, 0
		for i := range nodes {
			requestCtx, requestCancel := context.WithTimeout(ctx, time.Second)
			response, err := nodes[i].request(requestCtx, processHelperMessage{Op: "status"})
			requestCancel()
			if err != nil || response.MetaStatus == nil {
				allReady = false
				continue
			}
			statuses[i] = *response.MetaStatus
			if !statuses[i].Ready || !statuses[i].Enabled || statuses[i].Fault != nil {
				allReady = false
			}
			if statuses[i].Leader {
				recoveredLeader = i
				leaders++
			}
		}
		if allReady && leaders == 1 {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatalf("正确清单恢复后三节点Meta未Ready: statuses=%+v err=%v", statuses, ctx.Err())
		case <-time.After(100 * time.Millisecond):
		}
	}
	for i, status := range statuses {
		if !status.Ready || !status.Enabled || status.Fault != nil {
			mismatches = append(mismatches, fmt.Sprintf("正确清单恢复后Meta节点未Ready: node=%d status=%+v", i, status))
		}
	}
	if nodes[1].pid() != initialPIDs[0] || nodes[2].pid() != initialPIDs[1] {
		mismatches = append(mismatches, fmt.Sprintf("恢复A期间B/C进程发生变化: initial=%v current=[%d %d]", initialPIDs, nodes[1].pid(), nodes[2].pid()))
	}
	cluster.waitNodesActive(t, ctx, recoveredLeader)
	if len(mismatches) != 0 {
		t.Fatalf("Meta bootstrap清单错配断言失败（恢复路径已执行）:\n- %s", strings.Join(mismatches, "\n- "))
	}
}

// TestRuntimeCreationProofRefreshContinuesDuringSlowInitProbe验证慢速真实mTLS INIT_PROBE期间Meta leader仍会刷新本地创建证明。
func TestRuntimeCreationProofRefreshContinuesDuringSlowInitProbe(t *testing.T) {
	cluster := startThreeProcessCluster(t)
	ctx, cancel := context.WithTimeout(context.Background(), 150*time.Second)
	defer cancel()
	leader, _ := cluster.waitMetaReady(t, ctx)
	cluster.waitNodesActive(t, ctx, leader)

	definition := processQueueDefinition()
	createProcessQueue(t, ctx, cluster, leader, definition)
	if topology := cluster.waitQueueActive(t, ctx, leader, definition.UID); topology.Creation == nil || topology.Creation.TargetCount != 3 || uint32(len(topology.Receipts)) != 3 {
		t.Fatalf("慢连接前队列未真实取得完整三副本ACTIVE证明: creation=%+v receipts=%d", topology.Creation, len(topology.Receipts))
	}
	scope := logcodec.Scope{ClusterUID: "m2c-process-cluster", QueueUID: definition.UID, PartitionUID: "m2c-process-partition", OwnerGroupUID: "m2c-process-owner"}

	// 阻断A代理并回收真实A进程，使固定地址可由持有A证书的慢响应测试服务接管。
	cluster.network.proxies[0].setBlocked(true)
	cluster.nodes[0].kill()
	if err := cluster.nodes[0].waitForExit(ctx); err != nil {
		var exitErr *exec.ExitError
		if !errors.As(err, &exitErr) {
			t.Fatalf("等待A Runtime进程退出失败 pid=%d: %v", cluster.nodes[0].pid(), err)
		}
	}
	leader = waitProcessMetaLeaderAmongBC(t, ctx, cluster)
	leaderNodeUID := cluster.network.peers[leader].NodeUID
	gateBefore, err := readProcessCreationProof(ctx, cluster.nodes[leader], scope)
	prepareUntil := time.Now().Add(10 * time.Second)
	for (err != nil || !gateBefore.Valid || gateBefore.Started.IsZero()) && time.Now().Before(prepareUntil) {
		time.Sleep(100 * time.Millisecond)
		gateBefore, err = readProcessCreationProof(ctx, cluster.nodes[leader], scope)
	}
	if err != nil || !gateBefore.Valid || gateBefore.Closed || gateBefore.Started.IsZero() {
		t.Fatalf("A退出后Meta leader缺少仍有效的队列创建证明: leader=%s pid=%d proof=%+v err=%v", leaderNodeUID, cluster.nodes[leader].pid(), gateBefore, err)
	}

	slowServer := startSlowInitProbeServer(t, cluster.network)
	cluster.network.proxies[0].setBlocked(false)
	probe, err := slowServer.waitForLeaderProbe(ctx, leaderNodeUID)
	if err != nil {
		t.Fatalf("未观察到目标Meta leader发往A且保持阻塞的INIT_PROBE: leader=%s: %v", leaderNodeUID, err)
	}
	if probe.header.Scope.Kind != "META" || probe.header.ToNode != cluster.network.peers[0].NodeUID || probe.request.Kind != raftplane.ControlInitProbe {
		t.Fatalf("假A服务收到的请求并非目标Meta INIT_PROBE: header=%+v control=%+v", probe.header, probe.request)
	}
	if probe.header.FromNode != leaderNodeUID {
		t.Fatalf("慢INIT_PROBE发起节点与选定Meta leader不一致: got=%s want=%s header=%+v", probe.header.FromNode, leaderNodeUID, probe.header)
	}
	gateBefore, err = readProcessCreationProof(ctx, cluster.nodes[leader], scope)
	if err != nil || !gateBefore.Valid || gateBefore.Closed || gateBefore.Started.IsZero() {
		t.Fatalf("慢INIT_PROBE已到达后Meta leader创建证明失效: proof=%+v err=%v", gateBefore, err)
	}

	// 观察窗口小于现有5秒协调器/请求预算；慢服务收到并确认请求仍挂起后，最多2秒轮询本地started。
	observeUntil := time.Now().Add(2 * time.Second)
	var gateAfter processCreationProof
	for time.Now().Before(observeUntil) {
		gateAfter, err = readProcessCreationProof(ctx, cluster.nodes[leader], scope)
		if err != nil {
			t.Fatalf("慢INIT_PROBE期间读取leader本地creationGate失败: %v", err)
		}
		if gateAfter.Started.After(gateBefore.Started) {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	if slowServer.waiting.Load() == 0 || slowServer.released.Load() {
		t.Fatalf("观察窗口内慢服务请求意外结束或已释放: waiting=%d released=%t", slowServer.waiting.Load(), slowServer.released.Load())
	}
	if !gateAfter.Valid || gateAfter.Closed || !gateAfter.Started.After(gateBefore.Started) {
		t.Fatalf("慢INIT_PROBE仍在A服务端等待时Meta leader的creationGate.started未前移: before=%+v after=%+v leader=%s pid=%d", gateBefore, gateAfter, leaderNodeUID, cluster.nodes[leader].pid())
	}
	closeCtx, closeCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer closeCancel()
	if err := cluster.nodes[leader].closeAndWait(closeCtx); err != nil {
		t.Fatalf("慢INIT_PROBE仍未释放时关闭Meta leader未及时退出: %v", err)
	}
}

type processCreationProof struct {
	Valid   bool
	Started time.Time
	Closed  bool
}

func readProcessCreationProof(ctx context.Context, process *processNode, scope logcodec.Scope) (processCreationProof, error) {
	requestCtx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	response, err := process.request(requestCtx, processHelperMessage{Op: "creation-proof", Scope: &scope})
	if err != nil {
		return processCreationProof{}, err
	}
	var proof processCreationProof
	if err = json.Unmarshal(response.Value, &proof); err != nil {
		return processCreationProof{}, err
	}
	return proof, nil
}

func waitProcessMetaLeaderAmongBC(t *testing.T, ctx context.Context, cluster *processCluster) int {
	t.Helper()
	var last [2]metaraft.Status
	for {
		leaders := 0
		leader := -1
		allReady := true
		for slot, index := range []int{1, 2} {
			requestCtx, cancel := context.WithTimeout(ctx, time.Second)
			response, err := cluster.nodes[index].request(requestCtx, processHelperMessage{Op: "status"})
			cancel()
			if err != nil || response.MetaStatus == nil {
				allReady = false
				continue
			}
			last[slot] = *response.MetaStatus
			if !response.MetaStatus.Enabled || !response.MetaStatus.Ready || response.MetaStatus.Fault != nil {
				allReady = false
			}
			if response.MetaStatus.Leader {
				leaders++
				leader = index
			}
		}
		if allReady && leaders == 1 {
			return leader
		}
		select {
		case <-ctx.Done():
			t.Fatalf("A退出后B/C未形成健康Meta多数派: statuses=%+v err=%v", last, ctx.Err())
			return -1
		case <-time.After(100 * time.Millisecond):
		}
	}
}

type slowInitProbe struct {
	header  raftplane.Header
	request raftplane.ControlRequest
}

type slowInitProbeServer struct {
	server   *http.Server
	listener net.Listener
	release  chan struct{}
	once     sync.Once
	released atomic.Bool
	waiting  atomic.Int32
	probes   chan slowInitProbe
	serveErr chan error
}

func startSlowInitProbeServer(t *testing.T, network *processNetwork) *slowInitProbeServer {
	t.Helper()
	listener, err := net.Listen("tcp", network.listen[0])
	if err != nil {
		t.Fatalf("无法在A原后端地址启动慢INIT_PROBE服务 %s: %v", network.listen[0], err)
	}
	ca := x509.NewCertPool()
	if !ca.AppendCertsFromPEM(network.ca) {
		_ = listener.Close()
		t.Fatal("无法加载过程测试CA")
	}
	certificate, err := tls.X509KeyPair(network.leaves[0].certificate, network.leaves[0].key)
	if err != nil {
		_ = listener.Close()
		t.Fatalf("无法加载A服务端TLS身份: %v", err)
	}
	state := &slowInitProbeServer{listener: listener, release: make(chan struct{}), probes: make(chan slowInitProbe, 16), serveErr: make(chan error, 1)}
	mux := http.NewServeMux()
	mux.HandleFunc(raftplane.EndpointPath, func(writer http.ResponseWriter, request *http.Request) {
		probe, parseErr := readSlowInitProbe(request.Body)
		if parseErr != nil {
			http.Error(writer, "invalid raft control record", http.StatusBadRequest)
			return
		}
		state.waiting.Add(1)
		select {
		case state.probes <- probe:
		case <-request.Context().Done():
			state.waiting.Add(-1)
			return
		}
		select {
		case <-state.release:
		case <-request.Context().Done():
		}
		state.waiting.Add(-1)
		http.Error(writer, "slow probe released", http.StatusServiceUnavailable)
	})
	state.server = &http.Server{Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	tlsListener := tls.NewListener(listener, &tls.Config{MinVersion: tls.VersionTLS13, ClientAuth: tls.RequireAndVerifyClientCert, ClientCAs: ca, Certificates: []tls.Certificate{certificate}})
	go func() { state.serveErr <- state.server.Serve(tlsListener) }()
	t.Cleanup(func() {
		state.once.Do(func() { state.released.Store(true); close(state.release) })
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := state.server.Shutdown(shutdownCtx); err != nil {
			_ = state.server.Close()
		}
		_ = state.listener.Close()
		select {
		case <-state.serveErr:
		case <-time.After(5 * time.Second):
			t.Errorf("慢INIT_PROBE服务Serve goroutine未退出")
		}
	})
	return state
}

func (s *slowInitProbeServer) waitForLeaderProbe(ctx context.Context, leaderNodeUID string) (slowInitProbe, error) {
	for {
		select {
		case probe := <-s.probes:
			if probe.header.FromNode == leaderNodeUID && probe.header.ToNode != "" && probe.request.Kind == raftplane.ControlInitProbe {
				return probe, nil
			}
		case <-ctx.Done():
			return slowInitProbe{}, ctx.Err()
		}
	}
}

func readSlowInitProbe(body io.Reader) (slowInitProbe, error) {
	var out slowInitProbe
	var fixed [24]byte
	if _, err := io.ReadFull(body, fixed[:]); err != nil {
		return out, err
	}
	if string(fixed[:8]) != "RVMQRFT1" || binary.BigEndian.Uint16(fixed[8:10]) != 1 || fixed[10] != 2 || fixed[11] != 0 {
		return out, fmt.Errorf("invalid record fixed header: %x", fixed)
	}
	headerBytes := binary.BigEndian.Uint32(fixed[12:16])
	payloadBytes := binary.BigEndian.Uint64(fixed[16:24])
	if headerBytes == 0 || headerBytes > 4096 || payloadBytes == 0 || payloadBytes > 1<<20 {
		return out, fmt.Errorf("record length exceeds test bounds: header=%d payload=%d", headerBytes, payloadBytes)
	}
	headerRaw := make([]byte, int(headerBytes))
	if _, err := io.ReadFull(body, headerRaw); err != nil {
		return out, err
	}
	payloadRaw := make([]byte, int(payloadBytes))
	if _, err := io.ReadFull(body, payloadRaw); err != nil {
		return out, err
	}
	if err := json.Unmarshal(headerRaw, &out.header); err != nil {
		return out, err
	}
	if err := json.Unmarshal(payloadRaw, &out.request); err != nil {
		return out, err
	}
	return out, nil
}

// TestRuntimeThreeProcessesQueueCreationAndDurableBody验证创建屏障只在三副本都报告真实事实后激活。
func TestRuntimeThreeProcessesQueueCreationAndDurableBody(t *testing.T) {
	cluster := startThreeProcessCluster(t)
	ctx, cancel := context.WithTimeout(context.Background(), 150*time.Second)
	defer cancel()
	leader, _ := cluster.waitMetaReady(t, ctx)
	cluster.waitNodesActive(t, ctx, leader)

	definition := processQueueDefinition()
	key := createProcessQueue(t, ctx, cluster, leader, definition)
	topology := cluster.waitQueueActive(t, ctx, leader, definition.UID)
	if topology.Creation == nil || uint32(len(topology.Receipts)) != topology.Creation.TargetCount || topology.Creation.TargetCount != 3 {
		t.Fatalf("ACTIVE缺少完整三副本 readiness 证据: creation=%+v receipts=%+v", topology.Creation, topology.Receipts)
	}
	scope := logcodec.Scope{ClusterUID: "m2c-process-cluster", QueueUID: definition.UID, PartitionUID: "m2c-process-partition", OwnerGroupUID: "m2c-process-owner"}
	dataLeader := -1
	for i, process := range cluster.nodes {
		status, statusErr := process.request(ctx, processHelperMessage{Op: "status", Scope: &scope})
		if statusErr != nil || status.DataStatus == nil || !status.DataStatus.Enabled || status.DataStatus.Applied == 0 {
			// Ready是leader状态；follower只要求本地已启用并已应用Genesis及相关日志。
			t.Fatalf("node %d无ready data副本事实: status=%+v err=%v", i, status.DataStatus, statusErr)
		}
		if status.DataStatus.Leader && !status.DataStatus.Ready {
			t.Fatalf("data leader未进入Ready: %+v", status.DataStatus)
		}
		if status.DataStatus.Leader {
			dataLeader = i
		}
	}
	if dataLeader < 0 {
		t.Fatal("三个进程均未报告data leader")
	}
	body := []byte("body replicated by the real three-process Raft group")
	dataLeader = waitProcessDataLeader(t, ctx, cluster, scope)
	publishResult, err := publishProcessBody(ctx, cluster.nodes[dataLeader], key, scope, definition.Policy, "m2c-real-process-publish", body)
	if err != nil {
		t.Fatalf("真实data publish未APPLIED: %v", err)
	}
	for i, process := range cluster.nodes {
		readCtx, readCancel := context.WithTimeout(ctx, 20*time.Second)
		var replicaBody []byte
		for readCtx.Err() == nil {
			response, readErr := process.request(readCtx, processHelperMessage{Op: "read-body", Scope: &scope, EntryID: publishResult.EntryID})
			if readErr == nil {
				replicaBody = response.Body
				break
			}
			time.Sleep(100 * time.Millisecond)
		}
		readCancel()
		if string(replicaBody) != string(body) {
			t.Fatalf("node %d未从真实持久化副本读回原body: got=%q want=%q", i, replicaBody, body)
		}
	}
}

// TestRuntimeOldMetaLeaderCannotConfirmWithoutQuorum验证失去多数派后旧leader不确认新命令。
func TestRuntimeOldMetaLeaderCannotConfirmWithoutQuorum(t *testing.T) {
	cluster := startThreeProcessCluster(t)
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	leader, _ := cluster.waitMetaReady(t, ctx)
	key := processMembershipKey(t, ctx, cluster.nodes[leader])
	for i := range cluster.nodes {
		if i != leader {
			cluster.network.proxies[i].setBlocked(true)
		}
	}

	baselineProof := cluster.readMetaLocal(t, ctx, leader, metastore.Query{Kind: metastore.QueryNode, NodeUID: "no-quorum-node"})
	if baselineProof.Value.Found {
		t.Fatal("隔离前测试节点记录意外存在")
	}
	command := meta.Command{
		Kind: meta.CmdEnrollDataNode, ClusterUID: meta.ClusterUID("m2c-process-cluster"), MetaGroupUID: meta.MetaGroupUID("m2c-process-meta"),
		Admin:          &meta.AdminContext{ActionID: "no-quorum-write", Principal: "process-test", Reason: "验证无多数派不确认"},
		EnrollDataNode: &meta.EnrollDataNodeInput{NodeUID: "no-quorum-node", Endpoints: meta.EndpointSet{Raft: "127.0.0.1:6553"}, Binding: meta.CertificateBinding{SAN: "127.0.0.1", Fingerprint: [32]byte{1}}},
	}
	short, shortCancel := context.WithTimeout(ctx, 5*time.Second)
	defer shortCancel()
	_, err := cluster.nodes[leader].request(short, processHelperMessage{Op: "meta-propose", MetaCommand: &command, APIKey: key})
	if err == nil || errors.Is(err, context.Canceled) && short.Err() == nil {
		t.Fatalf("失去多数派的旧leader确认了提议，或未受超时约束: %v", err)
	}
	checkCtx, checkCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer checkCancel()
	currentProof := cluster.readMetaLocal(t, checkCtx, leader, metastore.Query{Kind: metastore.QueryNode, NodeUID: "no-quorum-node"})
	if currentProof.Value.Found {
		t.Fatalf("无多数派期间未确认的提议已经应用到Meta状态: %+v", currentProof.Value.Node)
	}
}

type processCluster struct {
	network *processNetwork
	nodes   []*processNode
}

func startThreeProcessCluster(t *testing.T) *processCluster {
	t.Helper()
	network := newProcessNetwork(t, 3)
	cluster := &processCluster{network: network, nodes: make([]*processNode, 3)}
	for i := range cluster.nodes {
		cluster.nodes[i] = startProcessNode(t, network.startJSON(i))
	}
	return cluster
}

func (c *processCluster) waitMetaReady(t *testing.T, ctx context.Context) (int, []metaraft.Status) {
	t.Helper()
	statuses := make([]metaraft.Status, len(c.nodes))
	for {
		leaders := 0
		leader := -1
		allReady := true
		for i, process := range c.nodes {
			requestCtx, cancel := context.WithTimeout(ctx, time.Second)
			response, err := process.request(requestCtx, processHelperMessage{Op: "status"})
			cancel()
			if err != nil || response.MetaStatus == nil {
				allReady = false
				continue
			}
			statuses[i] = *response.MetaStatus
			if !statuses[i].Ready || !statuses[i].Enabled || statuses[i].Fault != nil {
				allReady = false
			}
			if statuses[i].Leader {
				leaders++
				leader = i
			}
		}
		if allReady && leaders == 1 {
			return leader, statuses
		}
		select {
		case <-ctx.Done():
			t.Fatalf("等待真实三进程Meta quorum超时: leaders=%d statuses=%+v: %v", leaders, statuses, ctx.Err())
			return -1, statuses
		case <-time.After(100 * time.Millisecond):
		}
	}
}

func (c *processCluster) readMeta(t *testing.T, ctx context.Context, from int, query metastore.Query) metaraft.ReadProof {
	t.Helper()
	response, err := c.nodes[from].request(ctx, processHelperMessage{Op: "meta-read", Query: &query})
	if err != nil {
		t.Fatalf("线性Meta读取失败 query=%+v: %v", query, err)
	}
	var proof metaraft.ReadProof
	if err := json.Unmarshal(response.Value, &proof); err != nil {
		t.Fatalf("解析Meta ReadProof失败: %v", err)
	}
	return proof
}

func (c *processCluster) readMetaLocal(t *testing.T, ctx context.Context, from int, query metastore.Query) metaraft.LocalRead {
	t.Helper()
	response, err := c.nodes[from].request(ctx, processHelperMessage{Op: "meta-local-read", Query: &query})
	if err != nil {
		t.Fatalf("本地applied Meta读取失败 query=%+v: %v", query, err)
	}
	var read metaraft.LocalRead
	if err := json.Unmarshal(response.Value, &read); err != nil {
		t.Fatalf("解析本地Meta读取失败: %v", err)
	}
	return read
}

func (c *processCluster) waitNodesActive(t *testing.T, ctx context.Context, leader int) {
	t.Helper()
	for {
		active := true
		for i := range c.nodes {
			proof := c.readMeta(t, ctx, leader, metastore.Query{Kind: metastore.QueryNode, NodeUID: meta.NodeUID(c.network.peers[i].NodeUID)})
			if !proof.Value.Found || proof.Value.Node == nil || proof.Value.Node.State != meta.NodeActive {
				active = false
			}
		}
		if active {
			return
		}
		select {
		case <-ctx.Done():
			t.Fatalf("等待全部固定Meta成员激活超时: %v", ctx.Err())
			return
		case <-time.After(100 * time.Millisecond):
		}
	}
}

func (c *processCluster) waitQueueActive(t *testing.T, ctx context.Context, leader int, uid queue.QueueUID) metastore.QueueTopology {
	t.Helper()
	lastReconcile := ""
	lastAttempt := time.Time{}
	for {
		proof := c.readMeta(t, ctx, leader, metastore.Query{Kind: metastore.QueryQueueTopology, QueueUID: uid})
		if proof.Value.Found && proof.Value.Topology != nil && proof.Value.Topology.Definition.Mode == queue.ModeActive {
			return proof.Value.Topology.Clone()
		}
		if time.Since(lastAttempt) > 500*time.Millisecond {
			lastAttempt = time.Now()
			if _, err := c.nodes[leader].request(ctx, processHelperMessage{Op: "reconcile", CommandLine: string(uid)}); err != nil {
				lastReconcile = err.Error()
			} else {
				lastReconcile = "<nil>"
			}
		}
		select {
		case <-ctx.Done():
			var creation *meta.CreationRecord
			var receipts int
			if proof.Value.Topology != nil {
				creation = proof.Value.Topology.Creation
				receipts = len(proof.Value.Topology.Receipts)
			}
			statusFacts := make([]string, len(c.nodes))
			statusCtx, statusCancel := context.WithTimeout(context.Background(), 3*time.Second)
			for i := range c.nodes {
				scope := logcodec.Scope{ClusterUID: "m2c-process-cluster", QueueUID: uid, PartitionUID: "m2c-process-partition", OwnerGroupUID: "m2c-process-owner"}
				fact, statusErr := c.nodes[i].request(statusCtx, processHelperMessage{Op: "status", Scope: &scope})
				if statusErr != nil {
					statusFacts[i] = fmt.Sprintf("pid=%d status-error=%v", c.nodes[i].pid(), statusErr)
					continue
				}
				statusFacts[i] = fmt.Sprintf("pid=%d meta=%+v data=%+v routeFound=%t route=%+v", c.nodes[i].pid(), derefMetaStatus(fact.MetaStatus), derefDataStatus(fact.DataStatus), fact.RouteFound, fact.Route)
			}
			statusCancel()
			t.Fatalf("等待Queue进入ACTIVE超时: mode=%v creation=%+v receipts=%d lastReconcile=%s nodes=%+v err=%v", topologyMode(proof.Value.Topology), creation, receipts, lastReconcile, statusFacts, ctx.Err())
			return metastore.QueueTopology{}
		case <-time.After(100 * time.Millisecond):
		}
	}
}

func topologyMode(topology *metastore.QueueTopology) queue.QueueMode {
	if topology == nil {
		return "<missing>"
	}
	return topology.Definition.Mode
}

func derefMetaStatus(status *metaraft.Status) any {
	if status == nil {
		return "<missing>"
	}
	return *status
}

func derefDataStatus(status *partition.Status) any {
	if status == nil {
		return "<missing>"
	}
	return *status
}
