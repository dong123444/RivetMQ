package node

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	apiv1 "github.com/dong123444/RivetMQ/api/rivetmq/api/v1"
	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/metastore"
)

const (
	metaCapabilityOldBinaryEnv = "RIVETMQ_R1D_OLD_NODE_TEST_BINARY"
	metaCapabilityOldSHAEnv    = "RIVETMQ_R1D_OLD_NODE_TEST_SHA256"
	metaCapabilityOldSHA256    = "b251eadcc4b108cff82490be455ef2074b3bbf68a0c9f6a338eea7570a463174"
)

// TestMetaCapabilityMixedProcess以冻结的R1c测试程序作为旧voter，验证新旧进程共存。
func TestMetaCapabilityMixedProcess(t *testing.T) {
	oldBinary := os.Getenv(metaCapabilityOldBinaryEnv)
	if oldBinary == "" {
		t.Skipf("未设置%s，混版本进程验收未运行", metaCapabilityOldBinaryEnv)
	}
	oldSHA := strings.ToLower(strings.TrimSpace(os.Getenv(metaCapabilityOldSHAEnv)))
	if oldSHA == "" {
		t.Fatalf("提供了旧测试程序但未设置%s", metaCapabilityOldSHAEnv)
	}
	if oldSHA != metaCapabilityOldSHA256 {
		t.Fatalf("旧测试程序声明SHA-256不是冻结的R1c摘要: got=%s want=%s", oldSHA, metaCapabilityOldSHA256)
	}
	program, err := os.ReadFile(oldBinary)
	if err != nil {
		t.Fatalf("读取冻结的旧R1c测试程序: %v", err)
	}
	actualSHA := sha256.Sum256(program)
	if actual := hex.EncodeToString(actualSHA[:]); actual != oldSHA {
		t.Fatalf("旧R1c测试程序SHA-256不匹配: got=%s want=%s", actual, oldSHA)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()
	network := newProcessNetwork(t, 3)
	processes := make([]*processNode, 3)
	starts := make([]processStartJSON, 3)
	for i := range starts {
		starts[i] = network.startJSON(i)
	}
	// 固定RF3成员顺序：前两个使用当前测试程序，第三个使用冻结的R1c测试程序。
	processes[0] = startProcessNode(t, starts[0])
	processes[1] = startProcessNode(t, starts[1])
	processes[2] = startProcessNodeWithBinary(t, starts[2], oldBinary)
	t.Cleanup(func() {
		for _, process := range processes {
			if process == nil {
				continue
			}
			cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 12*time.Second)
			err := process.closeAndWait(cleanupCtx)
			cleanupCancel()
			if err != nil {
				// 不读取stderr：若Wait尚未完成，os/exec仍可能正在向bytes.Buffer写入。
				t.Errorf("清理混版本子进程失败 PID=%d: %v", process.pid(), err)
				continue
			}
			if strings.Contains(process.stderr.String(), "DATA RACE") {
				t.Errorf("子进程检测到DATA RACE PID=%d", process.pid())
			}
		}
	})
	for i, process := range processes {
		binary := "当前Go测试程序"
		if i == 2 {
			binary = oldBinary
		}
		t.Logf("混版本节点 replica=%d pid=%d binary=%s", i+1, process.pid(), binary)
	}

	cluster := &processCluster{network: network, nodes: processes}
	leader, statuses := cluster.waitMetaReady(t, ctx)
	if leader < 0 || !statuses[leader].Leader || !statuses[leader].Ready || statuses[leader].RunID == ([16]byte{}) {
		t.Fatalf("混版本Meta未稳定选主: leader=%d statuses=%+v", leader, statuses)
	}
	for i, status := range statuses {
		if !status.Ready || !status.Enabled || status.Fault != nil || len(status.ConfState.Voters) != 3 {
			t.Fatalf("混版本voter未进入固定RF3就绪状态: replica=%d status=%+v", i+1, status)
		}
	}

	// INIT_PROBE沿用旧控制协议，必须能在新旧程序之间双向完成。
	for _, direction := range []struct {
		from, to int
		label    string
	}{{0, 2, "新到旧"}, {2, 0, "旧到新"}} {
		response, probeErr := processes[direction.from].request(ctx, processHelperMessage{Op: "init-probe", CommandLine: starts[direction.to].NodeUID})
		if probeErr != nil || len(response.Value) == 0 {
			t.Fatalf("%s INIT_PROBE失败: fromPID=%d toNode=%s value=%s err=%v", direction.label, processes[direction.from].pid(), starts[direction.to].NodeUID, response.Value, probeErr)
		}
	}

	// 新进程聚合应识别旧进程缺少新端点，而不是把404误报为不支持v6。
	for _, newIndex := range []int{0, 1} {
		message, observeErr := processes[newIndex].request(ctx, processHelperMessage{Op: "meta-format-support"})
		if observeErr != nil {
			t.Fatalf("新节点聚合Meta格式能力失败: replica=%d pid=%d: %v", newIndex+1, processes[newIndex].pid(), observeErr)
		}
		var observed apiv1.GetMetaFormatSupportResponse
		if err := json.Unmarshal(message.Value, &observed); err != nil {
			t.Fatalf("解码新节点观察结果: replica=%d value=%s err=%v", newIndex+1, message.Value, err)
		}
		if observed.GetClusterUid() != starts[newIndex].ClusterUID || observed.GetMetaGroupUid() != starts[newIndex].MetaGroupUID || len(observed.GetVoters()) != 3 {
			t.Fatalf("新节点结果scope或固定voter集合不符: replica=%d response=%+v", newIndex+1, &observed)
		}
		old := observed.GetVoters()[2]
		if old.GetReplicaId() != 3 || old.GetNodeUid() != starts[2].NodeUID || old.GetState() != apiv1.MetaFormatProbeState_META_FORMAT_PROBE_STATE_UNKNOWN || old.GetReason() != apiv1.MetaFormatProbeReason_META_FORMAT_PROBE_REASON_ENDPOINT_UNAVAILABLE || len(old.GetDecodableMetaFrameVersions()) != 0 {
			t.Fatalf("旧R1c的404必须是UNKNOWN/ENDPOINT_UNAVAILABLE且不带能力声明: replica=%d voter=%+v", newIndex+1, old)
		}
		for _, index := range []int{0, 1} {
			voter := observed.GetVoters()[index]
			if voter.GetReplicaId() != uint64(index+1) || voter.GetNodeUid() != starts[index].NodeUID || voter.GetState() != apiv1.MetaFormatProbeState_META_FORMAT_PROBE_STATE_REPORTED || voter.GetReason() != apiv1.MetaFormatProbeReason_META_FORMAT_PROBE_REASON_NONE {
				t.Fatalf("新节点应返回本地格式观察: resultReplica=%d voter=%+v", newIndex+1, voter)
			}
			versions := voter.GetDecodableMetaFrameVersions()
			if len(versions) != 6 {
				t.Fatalf("新节点应报告v1..v6解码能力: voter=%+v", voter)
			}
			for version, got := range versions {
				if got != uint32(version+1) {
					t.Fatalf("新节点版本列表必须严格为1..6: voter=%+v", voter)
				}
			}
		}
	}

	// 通过三进程Meta命令和leader的线性读确认旧控制/复制仍工作。
	command := meta.Command{
		Kind: meta.CmdRegisterNode, ClusterUID: meta.ClusterUID(starts[0].ClusterUID), MetaGroupUID: meta.MetaGroupUID(starts[0].MetaGroupUID),
		Admin:        &meta.AdminContext{ActionID: "r1d-mixed-process-replication", Principal: "r1d-process-test", Reason: "验证R1c与R1d进程共存复制"},
		RegisterNode: &meta.RegisterNodeInput{Node: meta.NodeRecord{UID: "r1d-mixed-process-joining", Revision: 1, Endpoints: meta.EndpointSet{Raft: "127.0.0.1:6553"}, Binding: meta.CertificateBinding{SAN: "127.0.0.1", Fingerprint: [32]byte{1}}, State: meta.NodeJoining}},
	}
	proposal, err := processes[leader].request(ctx, processHelperMessage{Op: "meta-propose", MetaCommand: &command})
	if err != nil {
		t.Fatalf("混版本Meta提议失败: leader=%d pid=%d: %v", leader+1, processes[leader].pid(), err)
	}
	var applied meta.Result
	if err := json.Unmarshal(proposal.Value, &applied); err != nil || applied.Code != meta.CodeApplied {
		t.Fatalf("混版本Meta提议未真实应用: result=%+v value=%s err=%v", applied, proposal.Value, err)
	}
	readIndex := leader
	read, err := processes[readIndex].request(ctx, processHelperMessage{Op: "meta-read", Query: &metastore.Query{Kind: metastore.QueryNode, NodeUID: "r1d-mixed-process-joining"}})
	if err != nil {
		t.Fatalf("从leader线性读取混版本提交结果失败: replica=%d pid=%d: %v", readIndex+1, processes[readIndex].pid(), err)
	}
	var proof struct{ Value metastore.ReadValue }
	if err := json.Unmarshal(read.Value, &proof); err != nil || !proof.Value.Found || proof.Value.Node == nil || proof.Value.Node.State != meta.NodeJoining {
		t.Fatalf("leader线性读取未观察到已提交的混版本Meta命令: proof=%+v value=%s err=%v", proof.Value, read.Value, err)
	}

	// 逐一检查每个进程的本地状态，确认旧R1c也已实际应用。
	for i, process := range processes {
		for {
			local, localErr := process.request(ctx, processHelperMessage{Op: "meta-local-read", Query: &metastore.Query{Kind: metastore.QueryNode, NodeUID: "r1d-mixed-process-joining"}})
			if localErr == nil {
				var localRead struct{ Value metastore.ReadValue }
				localErr = json.Unmarshal(local.Value, &localRead)
				if localErr == nil && localRead.Value.Found && localRead.Value.Node != nil && localRead.Value.Node.State == meta.NodeJoining {
					break
				}
				if localErr == nil {
					localErr = fmt.Errorf("本地状态尚未应用JOINING记录: found=%t node=%+v", localRead.Value.Found, localRead.Value.Node)
				}
			}
			select {
			case <-ctx.Done():
				t.Fatalf("等待voter本地应用Meta记录超时 replica=%d pid=%d: last=%v; %v", i+1, process.pid(), localErr, ctx.Err())
			case <-time.After(100 * time.Millisecond):
			}
		}
		t.Logf("本地Meta已应用 replica=%d pid=%d node=%s state=%s", i+1, process.pid(), "r1d-mixed-process-joining", meta.NodeJoining)
	}

	// 优雅关闭后Wait捕获退出码，并确认所有stderr复制已结束再检查race标记。
	for i, process := range processes {
		if err := process.closeAndWait(ctx); err != nil {
			t.Fatalf("混版本子进程非零退出或关闭失败 replica=%d pid=%d: %v", i+1, process.pid(), err)
		}
		stderr := process.stderr.String()
		t.Logf("混版本子进程退出 replica=%d pid=%d exit=0 stderr_bytes=%d", i+1, process.pid(), len(stderr))
		if strings.Contains(stderr, "DATA RACE") {
			t.Fatalf("混版本子进程stderr检测到DATA RACE replica=%d pid=%d: %s", i+1, process.pid(), stderr)
		}
	}
}
