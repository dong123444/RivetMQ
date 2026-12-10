package node

import (
	"context"
	"crypto/sha256"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dong123444/RivetMQ/internal/auth"
	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/metastore"
	"github.com/dong123444/RivetMQ/internal/queue"
	"github.com/dong123444/RivetMQ/internal/raftplane"
)

func TestOwnDataLayoutOverTLSOnlyReturnsCurrentAssignedQueues(t *testing.T) {
	ctx, controller, data, _, input := ownDataGrantFixture(t)
	query := metastore.Query{Kind: metastore.QueryOwnDataAssignments, Limit: 1, Authority: &metastore.AuthorityQuery{Claim: input.Claim, Use: meta.AuthorityManagement, Instance: input.Claim.Instance, PublicKey: input.Claim.PublicKey}}
	read := func(q metastore.Query) *metastore.ReadValue {
		t.Helper()
		response, err := data.dataSession(ctx, raftplane.ControlRequest{Kind: raftplane.ControlOwnDataLayout, Nonce: randomNonce(), Query: &q})
		if err != nil || response.Proof == nil {
			t.Fatal("实际TLS自身布局读取失败", err)
		}
		return &response.Proof.Value
	}
	if page := read(query); !page.Found || page.Assignments == nil || len(page.Assignments.Partitions) != 0 || page.ServiceSession == nil {
		t.Fatal("无分配的D应取得当前空布局证明")
	}
	foreign := query.Clone()
	foreign.Kind, foreign.Limit, foreign.QueueUID = metastore.QueryOwnDataTopology, 0, input.Targets[0].QueueUID
	if denied := read(foreign); denied.Found || denied.Topology != nil || denied.ServiceSession != nil {
		t.Fatal("D读取了未分配给自己的队列拓扑")
	}
	definition, parts := createOwnLayoutForTest(t, ctx, controller, data)
	for i, uid := range definition.Partitions {
		page := read(query)
		if !page.Found || page.Assignments == nil || len(page.Assignments.Partitions) != 1 || page.Assignments.Partitions[0].UID != uid {
			t.Fatal("分页没有精确返回D自身有序分配")
		}
		if i+1 < len(parts) && page.Assignments.Next == nil || i+1 == len(parts) && page.Assignments.Next != nil {
			t.Fatal("分页末尾标记错误")
		}
		query.Cursor = page.Assignments.Next
	}
	current := foreign.Clone()
	current.QueueUID = definition.UID
	if topology := read(current); !topology.Found || topology.Topology == nil || len(topology.Topology.Partitions) != 3 || topology.Node == nil || topology.Node.UID != data.options.NodeUID {
		t.Fatal("D没有取得同事务当前身份及完整本机队列布局")
	}
	current.Authority.Claim.ActionID = "never-issued"
	if stale := read(current); stale.Found || stale.Topology != nil {
		t.Fatal("未授claim取得当前拓扑")
	}
	if data.meta.Load() != nil || len(data.groups) != 0 || data.dataAuthorityInstalled.Load() {
		t.Fatal("只读布局意外产生Meta、分区或业务资格")
	}
}

func createOwnLayoutForTest(t *testing.T, ctx context.Context, controller, data *Runtime) (meta.QueueDefinition, []meta.PartitionDefinition) {
	t.Helper()
	definition := meta.QueueDefinition{UID: "own-layout-q", Name: "own-layout-q", Revision: 1, Policy: queue.DefaultTaskPolicy(1), RF: 1, DevelopmentSingleNode: true, LifecycleEpoch: 1, Mode: queue.ModeCreating, Partitions: []queue.PartitionUID{"own-layout-p0", "own-layout-p1", "own-layout-p2"}}
	parts := make([]meta.PartitionDefinition, len(definition.Partitions))
	for i, uid := range definition.Partitions {
		parts[i] = meta.PartitionDefinition{UID: uid, QueueUID: definition.UID, OwnerGroupUID: queue.OwnerGroupUID(string(uid) + "-g"), PlacementEpoch: 1, State: meta.PartitionCreating, Replicas: []meta.ReplicaPlacement{{NodeUID: data.options.NodeUID, ReplicaID: uint64(31 + i)}}}
	}
	proposal, err := controller.ProposeMeta(ctx, meta.Command{Kind: meta.CmdCreateQueue, ClusterUID: controller.options.ClusterUID, MetaGroupUID: controller.options.MetaGroupUID, Admin: &meta.AdminContext{ActionID: "own-layout-create", Principal: "test", Reason: "真实D分配分页"}, CreateQueue: &meta.CreateQueueInput{Definition: definition, Partitions: parts}})
	if err != nil {
		t.Fatal(err)
	}
	if out := waitMetaOutcome(t, ctx, proposal.Done); out.Err != nil || out.Result.Code != meta.CodeApplied {
		t.Fatal(out)
	}
	return definition, parts
}

func TestDataPolicy(t *testing.T) {
	ctx, controller, data, _, input := ownDataGrantFixture(t)
	definition, _ := createOwnLayoutForTest(t, ctx, controller, data)
	data.serviceDataPausedForTest.Store(false)
	for {
		proof, err := controller.ReadMeta(ctx, metastore.Query{Kind: metastore.QueryQueueTopology, QueueUID: definition.UID})
		if err != nil {
			t.Fatal(err)
		}
		if proof.Value.Topology != nil && proof.Value.Topology.Definition.Mode == queue.ModeActive {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(25 * time.Millisecond):
		}
	}
	data.serviceDataPausedForTest.Store(true)
	q := metastore.Query{Kind: "OWN_DATA_POLICY", Authority: &metastore.AuthorityQuery{Claim: input.Claim, Use: meta.AuthorityManagement, Instance: input.Claim.Instance, PublicKey: input.Claim.PublicKey}}
	read := func(query metastore.Query) raftplane.ControlResponse {
		t.Helper()
		response, err := data.dataSession(ctx, raftplane.ControlRequest{Kind: raftplane.ControlOwnDataLayout, Nonce: randomNonce(), Query: &query})
		if err != nil || response.Proof == nil {
			t.Fatal("当前D缺少受限策略线性读取", err)
		}
		return response
	}
	if proof := read(q).Proof; !proof.Value.Found || len(proof.Value.PendingPolicyRollouts) != 0 {
		t.Fatal("初始策略视图错误")
	}
	for _, uid := range []queue.QueueUID{input.Targets[0].QueueUID, definition.UID} {
		current, err := controller.ReadMeta(ctx, metastore.Query{Kind: metastore.QueryQueueTopology, QueueUID: uid})
		if err != nil || current.Value.Topology == nil {
			t.Fatal(err)
		}
		p, err := controller.ProposeMeta(ctx, meta.Command{Kind: meta.CmdUpdateQueuePolicyRollout, ClusterUID: controller.options.ClusterUID, MetaGroupUID: controller.options.MetaGroupUID, Admin: &meta.AdminContext{ActionID: meta.ActionID("data-policy-" + string(uid)), Principal: "test", Reason: "D真实策略"}, UpdateQueuePolicyRollout: &meta.UpdateQueuePolicyRolloutInput{QueueUID: uid, ExpectedRevision: current.Value.Topology.Definition.Revision, Policy: queue.DefaultTaskPolicy(2)}})
		if err != nil {
			t.Fatal(err)
		}
		if out := waitMetaOutcome(t, ctx, p.Done); out.Err != nil || out.Result.Code != meta.CodeApplied {
			t.Fatal(out)
		}
	}
	proof := read(q).Proof
	if len(proof.Value.PendingPolicyRollouts) != 1 || proof.Value.PendingPolicyRollouts[0].QueueUID != definition.UID {
		t.Fatal("策略视图泄漏未分配队列", proof.Value.PendingPolicyRollouts)
	}
	bad := q.Clone()
	bad.Authority.Claim.ActionID = "never-issued-policy"
	if denied := read(bad).Proof; denied.Value.Found || denied.Value.PendingPolicyRollouts != nil {
		t.Fatal("未授来源读取策略")
	}
	data.serviceDataPausedForTest.Store(false)
	for {
		p, err := controller.ReadMeta(ctx, metastore.Query{Kind: metastore.QueryPolicyRollout, ActionID: meta.ActionID("data-policy-" + string(definition.UID))})
		if err != nil {
			t.Fatal(err)
		}
		if p.Value.PolicyRollout != nil && p.Value.PolicyRollout.Status() == meta.WorkflowConverged {
			for _, target := range p.Value.PolicyRollout.Targets {
				if target.Observation == nil || target.Observation.Claim != input.Claim || target.Observation.Use != meta.AuthorityData {
					t.Fatal("缺少D实际当前签名观察")
				}
			}
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal("D未自动安装并确认真实策略", ctx.Err())
		case <-time.After(25 * time.Millisecond):
		}
	}
	if data.meta.Load() != nil {
		t.Fatal("策略读取创建了本机Meta")
	}
}

func TestDataPolicyUnknown(t *testing.T) {
	previous := securityTestHooks.AfterNodeSessionWriteResult
	entered, release := make(chan meta.Command, 1), make(chan struct{})
	var once sync.Once
	unblock := func() { once.Do(func() { close(release) }) }
	defer unblock()
	var armed atomic.Bool
	var writes atomic.Int32
	var original atomic.Pointer[meta.Command]
	securityTestHooks.AfterNodeSessionWriteResult = func(c meta.Command, _ meta.Result) {
		if armed.Load() && c.Kind == meta.CmdRecordPolicyObservation {
			copy := c.Clone()
			original.CompareAndSwap(nil, &copy)
			if original.Load().Admin.ActionID != c.Admin.ActionID {
				return
			}
			writes.Add(1)
			select {
			case entered <- c.Clone():
			default:
			}
			<-release
		}
	}
	t.Cleanup(func() { securityTestHooks.AfterNodeSessionWriteResult = previous })
	ctx, controller, data, _, _ := ownDataGrantFixture(t)
	definition, _ := createOwnLayoutForTest(t, ctx, controller, data)
	data.serviceDataPausedForTest.Store(false)
	for {
		proof, err := controller.ReadMeta(ctx, metastore.Query{Kind: metastore.QueryQueueTopology, QueueUID: definition.UID})
		if err != nil {
			t.Fatal(err)
		}
		if proof.Value.Topology != nil && proof.Value.Topology.Definition.Mode == queue.ModeActive {
			definition = proof.Value.Topology.Definition
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(25 * time.Millisecond):
		}
	}
	data.serviceDataPausedForTest.Store(true)
	// 暂停标志不撤销已经进入周期任务的工作；拿满共享槽，等待既有策略任务真实退出。
	for i := 0; i < cap(data.refreshSlots); i++ {
		releaseSlot, err := data.acquireRefreshSlot(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer releaseSlot()
	}
	p, err := controller.ProposeMeta(ctx, meta.Command{Kind: meta.CmdUpdateQueuePolicyRollout, ClusterUID: controller.options.ClusterUID, MetaGroupUID: controller.options.MetaGroupUID, Admin: &meta.AdminContext{ActionID: "data-policy-unknown", Principal: "test", Reason: "真实响应丢失不重发"}, UpdateQueuePolicyRollout: &meta.UpdateQueuePolicyRolloutInput{QueueUID: definition.UID, ExpectedRevision: definition.Revision, Policy: queue.DefaultTaskPolicy(2)}})
	if err != nil {
		t.Fatal(err)
	}
	if out := waitMetaOutcome(t, ctx, p.Done); out.Err != nil || out.Result.Code != meta.CodeApplied {
		t.Fatal(out)
	}
	armed.Store(true)
	attempt, cancel := context.WithTimeout(ctx, 2*time.Second)
	done := make(chan error, 1)
	go func() { done <- data.reconcilePolicyRollouts(attempt) }()
	var command meta.Command
	select {
	case command = <-entered:
	case <-attempt.Done():
		t.Fatal("没有到达真实策略提交后响应窗口")
	}
	<-done
	cancel()
	entries, err := data.loadDataServiceJournal()
	if err != nil {
		t.Fatal(err)
	}
	unknown := false
	for _, entry := range entries {
		if entry.Command.Admin.ActionID == command.Admin.ActionID {
			unknown = entry.Result == nil
		}
	}
	if !unknown {
		t.Fatal("响应丢失未保留原策略UNKNOWN日志")
	}
	var result meta.Result
	for {
		result, err = data.submitPolicyCommand(ctx, command)
		if !errors.Is(err, auth.ErrResourceLimit) {
			break
		}
		// 原动作已在日志中，此处只等待只读确认槽，不发送另一份策略写入。
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(25 * time.Millisecond):
		}
	}
	if err != nil || result.Code != meta.CodeApplied || result.ActionID != command.Admin.ActionID || writes.Load() != 1 {
		t.Fatal("策略原动作查询发生重发或没有恢复首次结果", result, err, writes.Load())
	}
	unblock()
	operations, err := data.DataServiceOperations(ctx)
	if err != nil {
		t.Fatal(err)
	}
	operation := findDataServiceOperation(operations, command.Admin.ActionID)
	if operation == nil || operation.State != DataServiceResolved || operation.Result == nil || *operation.Result != result {
		t.Fatal("原策略确认没有持久化", operation)
	}
}

func TestDataOnlyRuntimeAutomaticallyHostsAndReopensAssignedWAL(t *testing.T) {
	ctx, controller, data, _, _ := ownDataGrantFixture(t)
	definition, _ := createOwnLayoutForTest(t, ctx, controller, data)
	data.serviceDataPausedForTest.Store(false)
	waitGroups := func(runtime *Runtime) {
		t.Helper()
		deadline := time.Now().Add(8 * time.Second)
		for time.Now().Before(deadline) {
			ready := true
			for _, uid := range definition.Partitions {
				group := runtime.groupForQueuePart(definition.UID, uid)
				if group == nil || !group.runner.Status().Enabled || group.runner.Status().Applied == 0 {
					ready = false
					break
				}
			}
			if ready {
				return
			}
			select {
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			case <-time.After(25 * time.Millisecond):
			}
		}
		t.Fatal("D未自动打开真实分配的Raft/WAL")
	}
	waitGroups(data)
	old := data.groupForQueuePart(definition.UID, definition.Partitions[0]).runner.Status()
	options := data.options
	if data.meta.Load() != nil || data.dataAuthorityInstalled.Load() {
		t.Fatal("打开WAL冒充Meta或DATA服务资格")
	}
	if err := data.Close(ctx); err != nil {
		t.Fatal("D协调器或分区未join关闭", err)
	}
	next := openDataRuntimeFixture(t, options)
	waitServiceOwnedForTest(t, ctx, next)
	next.serviceDataPausedForTest.Store(false)
	waitGroups(next)
	current := next.groupForQueuePart(definition.UID, definition.Partitions[0]).runner.Status()
	if current.RunID == old.RunID || current.Applied < old.Applied || next.bootID == data.bootID || next.meta.Load() != nil {
		t.Fatal("D重开未保留WAL或未更换运行身份")
	}
	if err := next.Close(ctx); err != nil {
		t.Fatal("恢复后的D关闭失败", err)
	}
	// 即使是完整真实WAL，复制到未分配scope目录也不能获得打开资格。
	dataRoot := filepath.Join(options.DataDir, "data")
	source := partitionDirectory(options.DataDir, partitionScope(string(options.ClusterUID), meta.PartitionDefinition{QueueUID: definition.UID, UID: definition.Partitions[0], OwnerGroupUID: queue.OwnerGroupUID(string(definition.Partitions[0]) + "-g")}))
	orphan := filepath.Join(dataRoot, "p-ffffffffffffffffffffffffffffffff")
	if err := os.CopyFS(orphan, os.DirFS(source)); err != nil {
		t.Fatal(err)
	}
	hashes := func() map[string][32]byte {
		t.Helper()
		out := make(map[string][32]byte)
		if err := filepath.WalkDir(dataRoot, func(path string, entry fs.DirEntry, err error) error {
			if err != nil {
				return err
			}
			if entry.IsDir() {
				return nil
			}
			raw, err := os.ReadFile(path)
			if err != nil {
				return err
			}
			out[path] = sha256.Sum256(raw)
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		return out
	}
	before := hashes()
	blocked := openDataRuntimeFixture(t, options)
	waitServiceOwnedForTest(t, ctx, blocked)
	if err := blocked.reconcileDataAssignments(ctx); err == nil || !strings.Contains(err.Error(), "不属于本机") {
		t.Fatal("未分配库存没有在打开前被拒绝", err)
	}
	blocked.groupsMu.RLock()
	opened := len(blocked.groups)
	blocked.groupsMu.RUnlock()
	if opened != 0 || !reflect.DeepEqual(before, hashes()) {
		t.Fatal("库存拒绝路径打开分区或改写原WAL")
	}
	if err := blocked.Close(ctx); err != nil {
		t.Fatal(err)
	}
}
