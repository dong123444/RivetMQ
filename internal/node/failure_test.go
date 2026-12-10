package node

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/dong123444/RivetMQ/internal/logcodec"
	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/metastore"
	"github.com/dong123444/RivetMQ/internal/partition"
	"github.com/dong123444/RivetMQ/internal/queue"
	"github.com/dong123444/RivetMQ/internal/storage"
)

// TestCreationCoordinatorProcessKillResumesCurrentAttempt重启真实Meta leader后沿用原attempt收敛创建。
func TestCreationCoordinatorProcessKillResumesCurrentAttempt(t *testing.T) {
	cluster := startThreeProcessCluster(t)
	ctx, cancel := context.WithTimeout(context.Background(), 180*time.Second)
	defer cancel()
	leader, _ := cluster.waitMetaReady(t, ctx)
	cluster.waitNodesActive(t, ctx, leader)
	blockedTarget := (leader + 1) % len(cluster.nodes)
	if err := armProcessInstallHook(ctx, cluster.nodes[blockedTarget], storage.BeforeDBCommit); err != nil {
		t.Fatal(err)
	}
	definition := processQueueDefinition()
	createProcessQueue(t, ctx, cluster, leader, definition)
	initial := waitProcessCreationAttempt(t, ctx, cluster, leader, definition.UID)
	if _, err := cluster.nodes[blockedTarget].waitEvent(ctx, "install-hook", string(storage.BeforeDBCommit)); err != nil {
		t.Fatalf("未到达真实分区初始化阻塞点: %v", err)
	}
	pending := cluster.readMeta(t, ctx, leader, metastore.Query{Kind: metastore.QueryQueueTopology, QueueUID: definition.UID})
	if pending.Value.Topology == nil || pending.Value.Topology.Definition.Mode != queue.ModeCreating || len(pending.Value.Topology.Receipts) >= 3 {
		t.Fatalf("夹具未停在真实未完成创建: %+v", pending.Value.Topology)
	}
	oldPID := cluster.nodes[leader].pid()
	cluster.nodes[leader].kill()

	remaining := make([]int, 0, 2)
	for index := range cluster.nodes {
		if index != leader {
			remaining = append(remaining, index)
		}
	}
	newLeader := cluster.waitMetaLeaderAmong(t, ctx, remaining)
	observed := waitProcessCreationAttempt(t, ctx, cluster, newLeader, definition.UID)
	if observed.AttemptID != initial.AttemptID || observed.Number != initial.Number || observed.PlanDigest != initial.PlanDigest {
		t.Fatalf("Meta coordinator进程退出后重建了attempt: before=%+v after=%+v", initial, observed)
	}
	stillPending := cluster.readMeta(t, ctx, newLeader, metastore.Query{Kind: metastore.QueryQueueTopology, QueueUID: definition.UID})
	if stillPending.Value.Topology == nil || stillPending.Value.Topology.Definition.Mode != queue.ModeCreating {
		t.Fatal("缺少目标readiness的新leader错误激活了Queue")
	}
	if _, err := cluster.nodes[blockedTarget].request(ctx, processHelperMessage{Op: "release-install-hook"}); err != nil {
		t.Fatal(err)
	}

	// 原节点沿用相同DataDir重新启动，验证BootID/RunID为新实例，随后旧attempt继续完成。
	restarted := startProcessNode(t, cluster.network.startJSON(leader))
	if restarted.pid() == oldPID || restarted.pid() == 0 {
		t.Fatalf("重启进程没有新的真实PID: before=%d after=%d", oldPID, restarted.pid())
	}
	cluster.nodes[leader] = restarted
	newLeader, _ = cluster.waitMetaReady(t, ctx)
	cluster.waitNodesActive(t, ctx, newLeader)
	topology := cluster.waitQueueActive(t, ctx, newLeader, definition.UID)
	if topology.Creation == nil || topology.Creation.AttemptID != initial.AttemptID || topology.Definition.Mode != queue.ModeActive {
		t.Fatalf("重启后未用同一attempt进入ACTIVE: %+v", topology)
	}
}

// TestThreeProcessesKillAndReopenNewRunID验证真实进程全停后从持久状态恢复到新的Raft RunID。
func TestThreeProcessesKillAndReopenNewRunID(t *testing.T) {
	cluster := startThreeProcessCluster(t)
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	cluster.waitMetaReady(t, ctx)
	oldBootIDs := make([][16]byte, len(cluster.nodes))
	oldRunIDs := make([][16]byte, len(cluster.nodes))
	for i, process := range cluster.nodes {
		oldBootIDs[i] = process.bootID
		status, err := process.request(ctx, processHelperMessage{Op: "status"})
		if err != nil || status.MetaStatus == nil {
			t.Fatalf("读取停机前Meta事实失败: %v", err)
		}
		oldRunIDs[i] = status.MetaStatus.RunID
	}
	for _, process := range cluster.nodes {
		process.kill()
	}
	for i := range cluster.nodes {
		cluster.nodes[i] = startProcessNode(t, cluster.network.startJSON(i))
		if cluster.nodes[i].bootID == oldBootIDs[i] {
			t.Fatalf("进程%d重启后复用了BootID", i)
		}
	}
	leader, statuses := cluster.waitMetaReady(t, ctx)
	if statuses[leader].AppliedIndex == 0 || statuses[leader].RunID == oldRunIDs[leader] {
		t.Fatalf("完整停机重开后Meta没有恢复applied状态或未更换RunID: old=%x now=%+v", oldRunIDs[leader], statuses[leader])
	}
	proof := cluster.readMeta(t, ctx, leader, metastore.Query{Kind: metastore.QueryMeta})
	if proof.Value.Meta.GenesisPosition.Index == 0 || proof.Value.Meta.AppliedPosition.Index < proof.Value.Meta.GenesisPosition.Index {
		t.Fatalf("完整停机重开未恢复可信Meta Genesis/applied: %+v", proof.Value.Meta)
	}
}

// TestSnapshotReceiverProcessKillWindows恢复真实跨进程snapshot传输的四个中断窗口，并验证suffix和重开。
func TestSnapshotReceiverProcessKillWindows(t *testing.T) {
	cluster := startThreeProcessCluster(t)
	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Second)
	defer cancel()
	metaLeader, _ := cluster.waitMetaReady(t, ctx)
	cluster.waitNodesActive(t, ctx, metaLeader)
	definition := processQueueDefinition()
	key := createProcessQueue(t, ctx, cluster, metaLeader, definition)
	topology := cluster.waitQueueActive(t, ctx, metaLeader, definition.UID)
	if topology.Creation == nil || len(topology.Receipts) != 3 {
		t.Fatalf("快照测试queue缺少三个ready receipt: %+v", topology)
	}
	scope := logcodec.Scope{ClusterUID: "m2c-process-cluster", QueueUID: definition.UID, PartitionUID: "m2c-process-partition", OwnerGroupUID: "m2c-process-owner"}
	dataLeader := waitProcessDataLeader(t, ctx, cluster, scope)
	base, err := publishProcessBody(ctx, cluster.nodes[dataLeader], key, scope, definition.Policy, "snapshot-base", []byte("body before the compacted snapshot"))
	if err != nil {
		t.Fatalf("发布快照前消息失败: %v", err)
	}
	if err = waitProcessApplied(t, ctx, cluster, scope, base.AppliedPosition.Index); err != nil {
		t.Fatal(err)
	}
	t.Logf("基准快照源 pid=%d 已追平正文 index=%d", cluster.nodes[dataLeader].pid(), base.AppliedPosition.Index)
	snapshotCtx, snapshotCancel := context.WithTimeout(ctx, 50*time.Second)
	_, err = cluster.nodes[dataLeader].request(snapshotCtx, processHelperMessage{Op: "snapshot", Scope: &scope})
	snapshotCancel()
	if err != nil {
		diagCtx, diagCancel := context.WithTimeout(context.Background(), 3*time.Second)
		diagnostic, diagErr := cluster.nodes[dataLeader].request(diagCtx, processHelperMessage{Op: "snapshot-diagnostics"})
		diagCancel()
		var traces string
		_ = json.Unmarshal(diagnostic.Value, &traces)
		t.Fatalf("创建基准snapshot并Compact失败: %v，采集进程栈错误=%v\n%s", err, diagErr, traces)
	}

	phases := []string{"stream-receive", "stream-manifest-published", "snapshot-before-step", "install:AFTER_WAL_SYNC"}
	var suffixResults []queue.Result
	expectedBodies := make(map[queue.EntryID][]byte)
	for index, phase := range phases {
		if index > 0 {
			// 每轮先恢复上一轮，再产生新的已Compact快照和位于快照之后的业务suffix。
			leader := waitProcessDataLeader(t, ctx, cluster, scope)
			prefix := fmt.Sprintf("snapshot-prefix-%d", index)
			prefixResult, publishErr := publishProcessBody(ctx, cluster.nodes[leader], key, scope, definition.Policy, prefix, []byte(prefix))
			if publishErr != nil {
				t.Fatalf("第%d轮发布snapshot前缀失败: %v", index, publishErr)
			}
			if err = waitProcessApplied(t, ctx, cluster, scope, prefixResult.AppliedPosition.Index); err != nil {
				t.Fatal(err)
			}
			if _, publishErr = cluster.nodes[leader].request(ctx, processHelperMessage{Op: "snapshot", Scope: &scope}); publishErr != nil {
				t.Fatalf("第%d轮刷新快照失败: %v", index, publishErr)
			}
		}
		leader := waitProcessDataLeader(t, ctx, cluster, scope)
		target := -1
		for i := range cluster.nodes {
			if i != leader {
				target = i
				break
			}
		}
		if target < 0 {
			t.Fatal("找不到快照接收follower")
		}
		cluster.network.proxies[target].setBlocked(true)
		oldProcess := cluster.nodes[target]
		oldStatus := processDataStatus(t, ctx, oldProcess, scope)
		oldProcess.kill()

		// 仍由source+另一副本构成quorum，snapshot compaction之后追加单独suffix。
		messageID := fmt.Sprintf("snapshot-suffix-%d", index)
		leader = waitProcessDataLeader(t, ctx, cluster, scope)
		if leader == target {
			t.Fatalf("目标离线后选出的source错误地指向目标节点%d", target)
		}
		prefixBody := []byte(fmt.Sprintf("snapshot-body-%d", index))
		prefixResult, publishErr := publishProcessBody(ctx, cluster.nodes[leader], key, scope, definition.Policy, fmt.Sprintf("snapshot-body-id-%d", index), prefixBody)
		if publishErr != nil {
			t.Fatalf("第%d轮离线target时发布snapshot数据失败: %v", index, publishErr)
		}
		snapshotResponse, snapshotErr := cluster.nodes[leader].request(ctx, processHelperMessage{Op: "snapshot", Scope: &scope})
		if snapshotErr != nil || snapshotResponse.Snapshot == nil {
			t.Fatalf("第%d轮source snapshot/Compact失败: manifest=%+v err=%v", index, snapshotResponse.Snapshot, snapshotErr)
		}
		manifest := *snapshotResponse.Snapshot
		if manifest.Index == 0 || manifest.Term == 0 || manifest.Generation == ([16]byte{}) {
			t.Fatalf("第%d轮source未给出可验证的已发布snapshot generation: %+v", index, manifest)
		}
		sourceAfterCompact := processDataStatus(t, ctx, cluster.nodes[leader], scope)
		if sourceAfterCompact.PersistedIndex < manifest.Index {
			t.Fatalf("第%d轮source未持久化snapshot对应的日志位置: persisted=%d manifest=%d", index, sourceAfterCompact.PersistedIndex, manifest.Index)
		}
		suffixBody := []byte(fmt.Sprintf("suffix-body-%d", index))
		suffix, publishErr := publishProcessBody(ctx, cluster.nodes[leader], key, scope, definition.Policy, messageID, suffixBody)
		if publishErr != nil {
			t.Fatalf("第%d轮追加snapshot后的suffix失败: %v", index, publishErr)
		}
		suffixResults = append(suffixResults, suffix)
		expectedBodies[prefixResult.EntryID] = append([]byte(nil), prefixBody...)
		expectedBodies[suffix.EntryID] = append([]byte(nil), suffixBody...)

		restarted := startProcessNode(t, cluster.network.startJSON(target))
		cluster.nodes[target] = restarted
		if phase == "install:AFTER_WAL_SYNC" {
			if err = armProcessPhase(ctx, restarted, "snapshot-before-step"); err != nil {
				t.Fatal(err)
			}
		} else if err = armProcessPhase(ctx, restarted, phase); err != nil {
			t.Fatal(err)
		}
		cluster.network.proxies[target].setBlocked(false)
		if phase == "install:AFTER_WAL_SYNC" {
			if _, err = restarted.waitEvent(ctx, "phase", "snapshot-before-step"); err != nil {
				t.Fatalf("未到达snapshot-before-step真实传输窗口: %v", err)
			}
			// 跳过marker第一次Sync，在HardState/entries第二次Sync已完成处阻塞。
			if err = armProcessInstallHook(ctx, restarted, storage.AfterWALSync, 1); err != nil {
				t.Fatal(err)
			}
			if err = releaseProcessPhase(ctx, restarted); err != nil {
				t.Fatal(err)
			}
			if _, err = restarted.waitEvent(ctx, "install-hook", string(storage.AfterWALSync)); err != nil {
				t.Fatalf("snapshot已进入owner Step，但未命中真实WAL同步安装hook: %v", err)
			}
		} else if _, err = restarted.waitEvent(ctx, "phase", phase); err != nil {
			t.Fatalf("snapshot stream未到达真实phase %s: %v", phase, err)
		}

		stalled := waitProcessDataStatus(t, ctx, restarted, scope, 0)
		if stalled.Applied >= manifest.Index {
			t.Fatalf("phase=%s时Raft Applied已越过尚未Step的snapshot: applied=%d manifest=%d oldApplied=%d", phase, stalled.Applied, manifest.Index, oldStatus.Applied)
		}
		t.Logf("snapshot crash window phase=%s pid=%d oldApplied=%d stalledApplied=%d snapshotIndex=%d suffixIndex=%d", phase, restarted.pid(), oldStatus.Applied, stalled.Applied, manifest.Index, suffix.AppliedPosition.Index)
		cluster.network.proxies[target].setBlocked(true)
		restarted.kill()

		// 保持网络隔离，先重放这个已退出副本的真实 WAL。Runtime 需要新服务声明才能重新挂载组。
		// 独占的手动 Runner 不运行选举或对外接纳，读取完成后释放目录给真实进程。
		start := cluster.network.startJSON(target)
		part := findPartition(topology.Partitions, scope.PartitionUID)
		if part == nil {
			t.Fatal("真实布局中缺少快照目标分区")
		}
		plan, planErr := buildPartitionPlan(scope.ClusterUID, start.NodeUID, topology.Definition, *part, topology.Nodes)
		if planErr != nil || plan.scope != scope {
			t.Fatalf("恢复探针未取得原始副本身份: %v", planErr)
		}
		probe, probeErr := partition.Open(partition.Options{DataDir: partitionDirectoryForIdentity(start.DataDir, scope, plan.identity), Identity: plan.identity, ManualTicks: true})
		if probeErr != nil {
			t.Fatalf("网络隔离期间原 WAL 重放失败: phase=%s err=%v", phase, probeErr)
		}
		beforeReconnect := probe.Status()
		closeCtx, releaseProbe := context.WithTimeout(ctx, 5*time.Second)
		probeErr = probe.Close(closeCtx)
		releaseProbe()
		if probeErr != nil || !beforeReconnect.Enabled || beforeReconnect.Applied != beforeReconnect.Commit {
			t.Fatalf("隔离期间 WAL 恢复事实无效: phase=%s status=%+v err=%v", phase, beforeReconnect, probeErr)
		}
		if phase != "install:AFTER_WAL_SYNC" && beforeReconnect.Applied >= manifest.Index {
			t.Fatalf("重开仍隔离时未Step的manifest伪造了Applied: phase=%s applied=%d snapshot=%d", phase, beforeReconnect.Applied, manifest.Index)
		}
		if phase == "install:AFTER_WAL_SYNC" && beforeReconnect.Applied != manifest.Index {
			t.Fatalf("安装窗口同步的WAL marker未恢复完整snapshot位置: applied=%d snapshot=%d", beforeReconnect.Applied, manifest.Index)
		}
		reopened := startProcessNode(t, start)
		cluster.nodes[target] = reopened
		cluster.network.proxies[target].setBlocked(false)
		catchupCtx, catchupCancel := context.WithTimeout(ctx, 45*time.Second)
		err = waitProcessApplied(t, catchupCtx, cluster, scope, suffix.AppliedPosition.Index)
		catchupCancel()
		if err != nil {
			t.Fatalf("phase=%s恢复后snapshot+suffix未追平: %v", phase, err)
		}
		for _, check := range []struct {
			id   queue.EntryID
			body []byte
		}{{prefixResult.EntryID, prefixBody}, {suffix.EntryID, suffixBody}} {
			response, readErr := reopened.request(ctx, processHelperMessage{Op: "read-body", Scope: &scope, EntryID: check.id})
			if readErr != nil || string(response.Body) != string(check.body) {
				t.Fatalf("phase=%s恢复后读回snapshot/suffix正文不匹配: got=%q want=%q err=%v", phase, response.Body, check.body, readErr)
			}
		}
	}

	// 最后生成新快照并真实关闭全部节点，再按同一根目录重开，验证新RunID和全部suffix正文。
	finalLeader := waitProcessDataLeader(t, ctx, cluster, scope)
	if _, err := cluster.nodes[finalLeader].request(ctx, processHelperMessage{Op: "snapshot", Scope: &scope}); err != nil {
		t.Fatalf("恢复后最终snapshot失败: %v", err)
	}
	oldDataRun := make([][16]byte, len(cluster.nodes))
	for i := range cluster.nodes {
		oldDataRun[i] = processDataStatus(t, ctx, cluster.nodes[i], scope).RunID
	}
	for _, process := range cluster.nodes {
		process.kill()
	}
	for i := range cluster.nodes {
		cluster.nodes[i] = startProcessNode(t, cluster.network.startJSON(i))
	}
	metaLeader, _ = cluster.waitMetaReady(t, ctx)
	for i, process := range cluster.nodes {
		status := waitProcessDataStatus(t, ctx, process, scope, suffixResults[len(suffixResults)-1].AppliedPosition.Index)
		if status.RunID == oldDataRun[i] {
			t.Fatalf("全节点重开后data replica %d复用了旧RunID", i)
		}
		for entryID, expected := range expectedBodies {
			read, readErr := process.request(ctx, processHelperMessage{Op: "read-body", Scope: &scope, EntryID: entryID})
			if readErr != nil {
				t.Fatalf("全节点重开后node%d读取正文失败: %v", i, readErr)
			}
			if string(read.Body) != string(expected) {
				t.Fatalf("全节点重开后node%d正文不匹配: entry=%+v got=%q want=%q", i, entryID, read.Body, expected)
			}
		}
	}
	cluster.waitNodesActive(t, ctx, metaLeader)
}

func processQueueDefinition() meta.QueueDefinition {
	return meta.QueueDefinition{UID: "m2c-process-queue", Name: "m2c-process-queue-name", Revision: 1, Policy: queue.DefaultTaskPolicy(1), RF: 3, LifecycleEpoch: 1, Mode: queue.ModeCreating, Partitions: []queue.PartitionUID{"m2c-process-partition"}}
}

func createProcessQueue(t *testing.T, ctx context.Context, cluster *processCluster, leader int, definition meta.QueueDefinition) string {
	t.Helper()
	clusterScope := meta.Resource{Kind: meta.ResourceCluster, ClusterUID: "m2c-process-cluster"}
	queueScope := meta.Resource{Kind: meta.ResourceQueue, ClusterUID: clusterScope.ClusterUID, QueueUID: definition.UID}
	role := meta.RoleRecord{ID: "process-queue-admin", Revision: 1, Grants: []meta.Grant{
		{Permission: meta.PermissionClusterConfigure, Resource: clusterScope},
		{Permission: meta.PermissionCredentialManage, Resource: clusterScope},
		{Permission: meta.PermissionQueueConfigure, Resource: queueScope},
		{Permission: meta.PermissionQueueInspect, Resource: queueScope},
		{Permission: meta.PermissionQueuePublish, Resource: queueScope},
	}}
	process := cluster.nodes[leader]
	key := bootstrapProcessAuthority(t, ctx, process, role)
	part := meta.PartitionDefinition{UID: "m2c-process-partition", QueueUID: definition.UID, OwnerGroupUID: "m2c-process-owner", PlacementEpoch: 1, State: meta.PartitionCreating, Replicas: []meta.ReplicaPlacement{{NodeUID: "m2c-node-1", ReplicaID: 1}, {NodeUID: "m2c-node-2", ReplicaID: 2}, {NodeUID: "m2c-node-3", ReplicaID: 3}}}
	command := meta.Command{Kind: meta.CmdCreateQueue, ClusterUID: "m2c-process-cluster", MetaGroupUID: "m2c-process-meta", Admin: &meta.AdminContext{ActionID: "process-create-queue", Principal: "process-test", Reason: "验证三副本readiness门禁"}, CreateQueue: &meta.CreateQueueInput{Definition: definition, Partitions: []meta.PartitionDefinition{part}}}
	response, err := process.request(ctx, processHelperMessage{Op: "meta-propose", MetaCommand: &command, APIKey: key})
	var result meta.Result
	if err != nil || json.Unmarshal(response.Value, &result) != nil || result.Code != meta.CodeApplied {
		t.Fatalf("真实进程队列创建未提交: code=%s err=%v", result.Code, err)
	}
	return key
}

func bootstrapProcessAuthority(t *testing.T, ctx context.Context, process *processNode, role meta.RoleRecord) string {
	t.Helper()
	key := newSecurityProcessKey(t)
	bootstrap := meta.Command{Kind: meta.CmdBootstrapSecurity, ClusterUID: "m2c-process-cluster", MetaGroupUID: "m2c-process-meta",
		Admin:             &meta.AdminContext{ActionID: "process-queue-bootstrap", Principal: "system:bootstrap", Reason: "准备真实进程的队列授权", Source: "test"},
		BootstrapSecurity: &meta.BootstrapSecurityInput{Credential: securityCredential(t, key, "process-test", []meta.RoleID{role.ID}), Role: role}}
	response, err := process.request(ctx, processHelperMessage{Op: "meta-propose", MetaCommand: &bootstrap})
	var result meta.Result
	if err != nil || json.Unmarshal(response.Value, &result) != nil || result.Code != meta.CodeApplied {
		t.Fatalf("真实进程安全初始化未提交: code=%s err=%v", result.Code, err)
	}
	for {
		if _, err = process.request(ctx, processHelperMessage{Op: "authenticate", APIKey: key.raw}); err == nil {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatalf("Meta leader 未安装当前管理授权: %v", err)
		case <-time.After(50 * time.Millisecond):
		}
	}
	return key.raw
}

func waitProcessCreationAttempt(t *testing.T, ctx context.Context, cluster *processCluster, leader int, uid queue.QueueUID) meta.CreationRecord {
	t.Helper()
	for {
		proof := cluster.readMeta(t, ctx, leader, metastore.Query{Kind: metastore.QueryQueueTopology, QueueUID: uid})
		if proof.Value.Topology != nil && proof.Value.Topology.Creation != nil {
			return *proof.Value.Topology.Creation
		}
		_, _ = cluster.nodes[leader].request(ctx, processHelperMessage{Op: "reconcile", CommandLine: string(uid)})
		select {
		case <-ctx.Done():
			t.Fatalf("等候开始Queue creation attempt超时: %v", ctx.Err())
			return meta.CreationRecord{}
		case <-time.After(100 * time.Millisecond):
		}
	}
}

func armProcessPhase(ctx context.Context, process *processNode, phase string) error {
	_, err := process.request(ctx, processHelperMessage{Op: "arm-phase", Phase: phase})
	return err
}

func releaseProcessPhase(ctx context.Context, process *processNode) error {
	_, err := process.request(ctx, processHelperMessage{Op: "release-phase"})
	return err
}

func armProcessInstallHook(ctx context.Context, process *processNode, point storage.Point, skip ...int) error {
	count := 0
	if len(skip) != 0 {
		count = skip[0]
	}
	_, err := process.request(ctx, processHelperMessage{Op: "arm-install-hook", HookPoint: string(point), HookSkip: count})
	return err
}

func publishProcessBody(ctx context.Context, process *processNode, key string, scope logcodec.Scope, policy queue.TaskPolicySnapshot, messageID string, body []byte) (queue.Result, error) {
	command := queue.Command{Kind: queue.CmdPublish, QueueUID: scope.QueueUID, PartitionUID: scope.PartitionUID, Publish: &queue.PublishInput{Policy: policy, Envelope: queue.MessageEnvelope{Metadata: queue.EnvelopeMetadata{MessageID: messageID}, Body: append([]byte(nil), body...)}}}
	var response processHelperMessage
	var err error
	for {
		status, waitErr := process.request(ctx, processHelperMessage{Op: "status", Scope: &scope})
		if waitErr != nil {
			return queue.Result{}, waitErr
		}
		if !status.DataServing {
			select {
			case <-ctx.Done():
				return queue.Result{}, ctx.Err()
			case <-time.After(50 * time.Millisecond):
				continue
			}
		}
		response, err = process.request(ctx, processHelperMessage{Op: "propose", Scope: &scope, QueueCommand: &command, APIKey: key})
		if err == nil {
			break
		}
		// 仅重试已明确未接纳的创建证明窗口；UNKNOWN不能自动重新提议。
		if err.Error() != ErrCreationProof.Error() {
			return queue.Result{}, err
		}
		select {
		case <-ctx.Done():
			return queue.Result{}, ctx.Err()
		case <-time.After(50 * time.Millisecond):
		}
	}
	var result queue.Result
	if err = json.Unmarshal(response.Value, &result); err != nil {
		return queue.Result{}, err
	}
	if result.Code != queue.CodeApplied || result.EntryID.Validate() != nil {
		return queue.Result{}, fmt.Errorf("真实Publish未APPLIED: %+v", result)
	}
	return result, nil
}

func processDataStatus(t *testing.T, ctx context.Context, process *processNode, scope logcodec.Scope) partition.Status {
	t.Helper()
	response, err := process.request(ctx, processHelperMessage{Op: "status", Scope: &scope})
	if err != nil {
		t.Fatalf("读取进程PID=%d的data事实失败: %v", process.pid(), err)
	}
	if response.DataStatus == nil {
		t.Fatalf("进程PID=%d没有打开指定data group: scope=%+v meta=%+v", process.pid(), scope, response.MetaStatus)
	}
	return *response.DataStatus
}

func waitProcessDataStatus(t *testing.T, ctx context.Context, process *processNode, scope logcodec.Scope, applied uint64) partition.Status {
	t.Helper()
	for {
		statusCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
		response, err := process.request(statusCtx, processHelperMessage{Op: "status", Scope: &scope})
		cancel()
		if err == nil && response.DataStatus != nil && response.DataStatus.Enabled && response.DataStatus.Applied >= applied {
			return *response.DataStatus
		}
		select {
		case <-ctx.Done():
			t.Fatalf("等待PID=%d data applied>= %d失败: err=%v status=%+v", process.pid(), applied, err, response.DataStatus)
			return partition.Status{}
		case <-time.After(100 * time.Millisecond):
		}
	}
}

func waitProcessApplied(t *testing.T, ctx context.Context, cluster *processCluster, scope logcodec.Scope, applied uint64) error {
	t.Helper()
	statuses := make([]any, len(cluster.nodes))
	for {
		all := true
		for i, process := range cluster.nodes {
			requestCtx, cancel := context.WithTimeout(ctx, time.Second)
			response, err := process.request(requestCtx, processHelperMessage{Op: "status", Scope: &scope})
			cancel()
			statuses[i] = fmt.Sprintf("pid=%d meta=%+v data=%+v route=%+v error=%v", process.pid(), derefMetaStatus(response.MetaStatus), derefDataStatus(response.DataStatus), response.Route, err)
			if err == nil && response.DataStatus != nil && !response.DataStatus.Enabled && response.DataStatus.Fault != "" {
				return fmt.Errorf("副本已停用: %v", statuses)
			}
			if err != nil || response.DataStatus == nil || !response.DataStatus.Enabled || response.DataStatus.Applied < applied {
				all = false
				_ = i
			}
		}
		if all {
			return nil
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("等待三副本Applied追至%d超时: statuses=%v: %w", applied, statuses, ctx.Err())
		case <-time.After(100 * time.Millisecond):
		}
	}
}

func waitProcessDataLeader(t *testing.T, ctx context.Context, cluster *processCluster, scope logcodec.Scope) int {
	t.Helper()
	for {
		for i, process := range cluster.nodes {
			requestCtx, cancel := context.WithTimeout(ctx, time.Second)
			response, err := process.request(requestCtx, processHelperMessage{Op: "status", Scope: &scope})
			cancel()
			if err == nil && response.DataStatus != nil && response.DataStatus.Enabled && response.DataStatus.Leader && response.DataStatus.Ready {
				return i
			}
		}
		select {
		case <-ctx.Done():
			t.Fatalf("等待data leader/Ready超时: %v", ctx.Err())
			return -1
		case <-time.After(100 * time.Millisecond):
		}
	}
}

func (c *processCluster) waitMetaLeaderAmong(t *testing.T, ctx context.Context, indices []int) int {
	t.Helper()
	for {
		for _, index := range indices {
			requestCtx, cancel := context.WithTimeout(ctx, time.Second)
			response, err := c.nodes[index].request(requestCtx, processHelperMessage{Op: "status"})
			cancel()
			if err == nil && response.MetaStatus != nil && response.MetaStatus.Enabled && response.MetaStatus.Ready && response.MetaStatus.Leader {
				return index
			}
		}
		select {
		case <-ctx.Done():
			t.Fatalf("等待剩余Meta进程选举新leader超时: %v", ctx.Err())
			return -1
		case <-time.After(100 * time.Millisecond):
		}
	}
}
