package node

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	apiv1 "github.com/dong123444/RivetMQ/api/rivetmq/api/v1"
	"github.com/dong123444/RivetMQ/client"
	"github.com/dong123444/RivetMQ/internal/auth"
	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/metalog"
	"github.com/dong123444/RivetMQ/internal/metaraft"
	"github.com/dong123444/RivetMQ/internal/metastore"
	"github.com/dong123444/RivetMQ/internal/queue"
	"go.etcd.io/bbolt"
	"go.etcd.io/raft/v3/raftpb"
)

func TestServiceHistoryBeyond4096CompletedEpochs(t *testing.T) {
	f := newPublicRuntimeFixtureWithTimeout(t, 35*time.Minute)
	policy := queue.DefaultTaskPolicy(1)
	policy.TerminalResultRetention = 2 * time.Hour
	target := createPublicTestQueueWithPolicy(t, f, 1, policy)
	queueTarget := client.QueueTarget{ClusterUID: target.GetClusterUid(), QueueUID: target.GetQueueUid(), PartitionUID: target.GetPartitionUid(), PlacementEpoch: target.GetPlacementEpoch()}
	ref := client.QueueRef{UID: queueTarget.QueueUID}
	first := waitServiceOwnedForTest(t, f.ctx, f.runtime)
	if first.Claim.Instance.ServiceEpoch != 1 {
		t.Fatal("初始真实服务代次应为 1", first.Claim.Instance)
	}
	const firstMessage = "long-history-epoch-1"
	var retained client.EntryID
	exercise := func(messageID string) {
		t.Helper()
		ready, stop := context.WithTimeout(f.ctx, 35*time.Second)
		defer stop()
		probeDone, probeStopped := make(chan struct{}), make(chan struct{})
		go func() {
			defer close(probeStopped)
			select {
			case <-probeDone:
			case <-time.After(15 * time.Second):
				status := f.runtime.MetaStatus()
				t.Logf("历史重开就绪诊断消息=%s term=%d commit=%d applied=%d pending_proposals=%d pending_reads=%d", messageID, status.Term, status.CommitIndex, status.AppliedIndex, status.PendingProposals, status.PendingReads)
				buffer := make([]byte, 4<<20)
				n := runtime.Stack(buffer, true)
				for _, stack := range strings.Split(string(buffer[:n]), "\n\n") {
					if strings.Contains(stack, "metaraft.(*Runner).ownerLoop") || strings.Contains(stack, "metastore.(*StateStore).Query") || strings.Contains(stack, "metastore.(*StateStore).ApplyCommand") || strings.Contains(stack, "node.(*Runtime).registerService") {
						t.Log(stack)
					}
				}
			}
		}()
		defer func() {
			close(probeDone)
			<-probeStopped
		}()
		sdk := newPublicOperationSDK(t, f)
		defer closePublicProcessClient(t, sdk)
		for {
			description, err := sdk.Admin().DescribeQueue(ready, ref)
			if err == nil && len(description.Partitions) == 1 && description.Partitions[0].Ready {
				break
			}
			select {
			case <-ready.Done():
				t.Log(publicProcessEnforcementDiagnostics(f.ctx, f.runtime))
				t.Fatal("真实重开后未恢复公共 DATA 路由", messageID, err)
			case <-time.After(35 * time.Millisecond):
			}
		}
		exerciseDataSDKMessage(t, ready, sdk, queueTarget.ClusterUID, queueTarget.QueueUID, queueTarget.PartitionUID, messageID)
		page, err := sdk.Admin().LookupMessageIDs(ready, queueTarget, client.ConsistencyLinearizable, firstMessage, client.PageRequest{Limit: 4})
		if err != nil || len(page.Items) != 1 || page.Items[0].State != apiv1.TaskState_TASK_STATE_COMPLETED || page.Items[0].Entry.PartitionUID != queueTarget.PartitionUID {
			t.Fatal("首次已确认消息在线性查询中丢失", page, err)
		}
		if retained != (client.EntryID{}) && retained != page.Items[0].Entry {
			t.Fatal("重开改写了原消息位置", retained, page.Items[0].Entry)
		}
		retained = page.Items[0].Entry
	}
	exercise(firstMessage)
	firstAction, err := f.runtime.ReadMeta(f.ctx, metastore.Query{Kind: metastore.QueryAction, ActionID: first.Claim.ActionID})
	if err != nil || firstAction.Value.Action == nil {
		t.Fatal("缺少首代启动原始回执", err)
	}
	original := *firstAction.Value.Action
	for _, priorEpoch := range []uint64{1, 2049, 4098} {
		owned := waitServiceOwnedForTest(t, f.ctx, f.runtime)
		previous := owned.Claim
		node, err := f.runtime.ReadMeta(f.ctx, metastore.Query{Kind: metastore.QueryNode, NodeUID: f.options.NodeUID})
		if err != nil || node.Value.Node == nil || node.Value.Node.State != meta.NodeActive {
			t.Fatal("预置历史缺少节点权威目录", err)
		}
		group := f.runtime.groupForQueuePart(queue.QueueUID(queueTarget.QueueUID), queue.PartitionUID(queueTarget.PartitionUID))
		if group == nil {
			t.Fatal("重开前真实数据副本不存在")
		}
		oldData := group.runner.Status()
		if err := f.runtime.Close(f.ctx); err != nil {
			t.Fatal("关闭前一采样点的 Runtime 失败", err)
		}
		if previous.Instance.ServiceEpoch < priorEpoch {
			previous = appendSignedServiceHistory(t, f.options, *node.Value.Node, previous, priorEpoch)
			confirmed := readRestartPredecessor(t, f.ctx, f.options, previous)
			storeRestartPredecessor(t, f.options, owned, confirmed)
		}
		next, err := Open(f.ctx, f.options)
		if err != nil {
			t.Fatal("真实 Runtime 原目录重开失败", priorEpoch, err)
		}
		t.Cleanup(func() {
			ctx, stop := context.WithTimeout(context.Background(), 12*time.Second)
			defer stop()
			if err := next.Close(ctx); err != nil {
				t.Errorf("关闭采样 Runtime: %v", err)
			}
		})
		f.runtime = next
		claimCtx, stop := context.WithTimeout(f.ctx, 35*time.Second)
		joined := waitServiceOwnedForTest(t, claimCtx, next)
		stop()
		if joined.Claim.Instance.ServiceEpoch != priorEpoch+1 || joined.Claim.Instance.BootID == previous.Instance.BootID || joined.Claim.PublicKey == previous.PublicKey || joined.Claim.Position.Compare(previous.Position) <= 0 {
			t.Fatal("冷开没有在已验证前代后取得严格后继", priorEpoch, joined.Claim)
		}
		exercise(fmt.Sprintf("long-history-epoch-%d", priorEpoch+1))
		current := next.groupForQueuePart(queue.QueueUID(queueTarget.QueueUID), queue.PartitionUID(queueTarget.PartitionUID))
		if current == nil || current.runner.Status().RunID == oldData.RunID || current.runner.Status().Applied < oldData.Applied || current.plan.identity.ReplicaID != group.plan.identity.ReplicaID {
			t.Fatal("长历史重启未恢复原数据副本", priorEpoch)
		}
		archived, err := next.ReadMeta(f.ctx, metastore.Query{Kind: metastore.QueryAction, ActionID: first.Claim.ActionID})
		if err != nil || archived.Value.Action == nil || *archived.Value.Action != original {
			t.Fatal("长历史重开后首次动作回执发生变化", priorEpoch, err)
		}
		t.Logf("真实 Runtime 自原目录恢复至代次 %d，原消息位置与首次启动回执已核对", priorEpoch+1)
	}
}

// 批量写入测试目录的真实 Meta WAL，随后由真实 MetaRaft 重放并校验每条命令。
func appendSignedServiceHistory(t *testing.T, options Options, record meta.NodeRecord, previous meta.ServiceClaim, lastEpoch uint64) meta.ServiceClaim {
	t.Helper()
	directory, err := metastore.OpenDirectory(filepath.Join(options.DataDir, "meta"), options.MetaIdentity(), metastore.DefaultLimits())
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := directory.Close(); err != nil {
			t.Errorf("关闭历史测试 WAL 目录: %v", err)
		}
	}()
	wal, recovered, err := metastore.OpenWAL(directory, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := wal.Close(); err != nil {
			t.Errorf("关闭历史测试 WAL: %v", err)
		}
	}()
	state := recovered.HardState
	if recovered.New || state.Commit != uint64(len(recovered.Entries)) || state.Term == 0 {
		t.Fatal("历史夹具要求真实关闭后完整提交的 Meta WAL", state)
	}
	entries := make([]raftpb.Entry, 0, 2*(lastEpoch-previous.Instance.ServiceEpoch))
	emit := func(command meta.Command) queue.Position {
		t.Helper()
		index := state.Commit + uint64(len(entries)) + 1
		frame := metalog.Frame{Scope: metalog.Scope{ClusterUID: options.ClusterUID, MetaGroupUID: options.MetaGroupUID}, Origin: metalog.Origin{ReplicaID: localMetaReplica(options), RunID: directory.RunID(), Sequence: index}, Command: command}
		data, err := metalog.Encode(frame)
		if err != nil {
			t.Fatal("历史命令编码失败", command.Kind, err)
		}
		entries = append(entries, raftpb.Entry{Type: raftpb.EntryNormal, Index: index, Term: state.Term, Data: data})
		return queue.Position{Index: index}
	}
	for epoch := previous.Instance.ServiceEpoch + 1; epoch <= lastEpoch; epoch++ {
		signer, err := auth.NewSessionSigner()
		if err != nil {
			t.Fatal(err)
		}
		boot, nonce := randomNonce(), randomNonce()
		admin := meta.AdminContext{ActionID: meta.ActionID(fmt.Sprintf("runtime-history-start-%d", epoch)), Principal: "node:" + string(record.UID), Reason: "构造已提交的持久服务历史"}
		start, err := signer.SignServiceStart(options.ClusterUID, options.MetaGroupUID, admin, meta.BeginServiceTakeoverInput{
			NodeUID: record.UID, ExpectedEpoch: previous.Instance.ServiceEpoch, ExpectedBootID: previous.Instance.BootID,
			Start:   meta.ServiceStartProof{Identity: meta.ServiceBootIdentity{NodeUID: record.UID, BootID: boot}, Nonce: nonce},
			Receipt: meta.InitReceipt{NodeUID: record.UID, Revision: record.Revision, Endpoints: record.Endpoints, Binding: record.Binding, BootID: boot, Nonce: nonce, Capacity: 1},
		})
		if err != nil {
			t.Fatal("签署预置代次失败", epoch, err)
		}
		position := emit(meta.Command{Kind: meta.CmdBeginServiceTakeover, ClusterUID: options.ClusterUID, MetaGroupUID: options.MetaGroupUID, Admin: &admin, BeginServiceTakeover: &start})
		previous = meta.ServiceClaim{ClusterUID: options.ClusterUID, MetaGroupUID: options.MetaGroupUID, Instance: meta.ServiceInstanceID{NodeUID: record.UID, BootID: boot, ServiceEpoch: epoch}, PublicKey: signer.PublicKey(), ActionID: admin.ActionID, Position: position}
		registration, err := signer.SignRegistration(options.ClusterUID, meta.RegisterServiceInput{Claim: previous, Instance: previous.Instance, PublicKey: previous.PublicKey, ProofNonce: randomNonce()})
		if err != nil {
			t.Fatal("签署预置代次登记失败", epoch, err)
		}
		registerAdmin := meta.AdminContext{ActionID: meta.ActionID(fmt.Sprintf("runtime-history-register-%d", epoch)), Principal: "node:" + string(record.UID), Reason: "登记持久服务历史"}
		emit(meta.Command{Kind: meta.CmdRegisterService, ClusterUID: options.ClusterUID, MetaGroupUID: options.MetaGroupUID, Admin: &registerAdmin, RegisterService: &registration})
	}
	state.Commit += uint64(len(entries))
	if err := wal.Persist(state, entries); err != nil {
		t.Fatal("批量同步合法历史 WAL 失败", lastEpoch, err)
	}
	t.Logf("已同步至服务代次 %d 的签名历史，Meta Commit=%d，开始实际重放", lastEpoch, state.Commit)
	return previous
}

func readRestartPredecessor(t *testing.T, ctx context.Context, options Options, expected meta.ServiceClaim) ownedServiceClaim {
	t.Helper()
	started := time.Now()
	runner, err := metaraft.Open(metaraft.Options{DataDir: filepath.Join(options.DataDir, "meta"), Identity: options.MetaIdentity(), BootstrapDigest: options.metaBootstrapDigest(), InitialCatalog: options.initialCatalog()})
	if err != nil {
		t.Fatal("打开真实历史 MetaRaft 失败", err)
	}
	defer func() {
		stopCtx, stop := context.WithTimeout(context.Background(), 15*time.Second)
		defer stop()
		if err := runner.Close(stopCtx); err != nil {
			t.Errorf("关闭历史重放 MetaRaft: %v", err)
		}
	}()
	for {
		status := runner.Status()
		if status.Fault != nil {
			t.Fatalf("历史重放失败: code=%s lastTrusted=%d applied=%d commit=%d elapsed=%s: %v",
				status.Fault.Code, status.Fault.LastTrustedIndex, status.AppliedIndex, status.CommitIndex,
				time.Since(started).Round(time.Millisecond), status.Fault.Cause)
		}
		if status.Leader && status.Ready && status.AppliedIndex >= expected.Position.Index+1 {
			t.Logf("历史重放完成: serviceEpoch=%d applied=%d elapsed=%s",
				expected.Instance.ServiceEpoch, status.AppliedIndex, time.Since(started).Round(time.Millisecond))
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal("历史重放未追至采样点", status.AppliedIndex, expected.Position, ctx.Err())
		case <-time.After(50 * time.Millisecond):
		}
	}
	read := func(query metastore.Query) metastore.ReadValue {
		t.Helper()
		proof, err := runner.ReadLinearizable(ctx, metaraft.ReadRequest{RequestID: randomNonce(), Query: query})
		if err != nil || proof.ReadIndex < expected.Position.Index || !proof.Value.Found {
			t.Fatal("采样前代的线性 Meta 事实缺失", query.Kind, err)
		}
		return proof.Value
	}
	action := read(metastore.Query{Kind: metastore.QueryAction, ActionID: expected.ActionID}).Action
	if action == nil || action.FirstResult.Code != meta.CodeApplied || action.FirstResult.AppliedPosition != expected.Position || action.FirstResult.Revision != expected.Instance.ServiceEpoch {
		t.Fatal("采样前代的真实接管回执不符", action)
	}
	audit := read(metastore.Query{Kind: metastore.QueryAudit, AuditSequence: action.AuditSequence}).Audit
	head := read(metastore.Query{Kind: metastore.QueryServiceSession, NodeUID: expected.Instance.NodeUID}).ServiceSession
	registered := read(metastore.Query{Kind: metastore.QueryService, Instance: expected.Instance}).Service
	if audit == nil || audit.Kind != meta.CmdBeginServiceTakeover || audit.Sequence != action.AuditSequence || audit.Fingerprint != action.Fingerprint || audit.Result != action.FirstResult || audit.AfterServiceSession == nil ||
		head == nil || *audit.AfterServiceSession != *head || head.Instance != expected.Instance || head.PublicKey != expected.PublicKey || head.ClaimActionID != expected.ActionID || head.ClaimPosition != expected.Position ||
		registered == nil || registered.ID != expected.Instance || registered.PublicKey != expected.PublicKey || registered.RegisteredPosition.Index != expected.Position.Index+1 {
		t.Fatal("采样点缺少互相匹配的接管审计、最新 head 和登记回执", expected.Instance)
	}
	return ownedServiceClaim{Claim: expected, ActionFingerprint: action.Fingerprint, AuditSequence: action.AuditSequence}
}

// 测试目录只持久化已通过线性 Meta 核对的前代，实际后继仍由启动 worker 申请。
func storeRestartPredecessor(t *testing.T, options Options, before, confirmed ownedServiceClaim) {
	t.Helper()
	state, err := openNodeState(options)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := state.Close(); err != nil {
			t.Errorf("释放前代测试目录独占: %v", err)
		}
	}()
	_, pending, current, found, err := state.ReadCurrent()
	if err != nil || pending || !found || current != before || confirmed.Claim.Instance.ServiceEpoch <= current.Claim.Instance.ServiceEpoch || confirmed.AuditSequence <= current.AuditSequence || confirmed.Claim.Position.Compare(current.Claim.Position) <= 0 {
		t.Fatal("采样前代缺少单调已确认的本地来源", found, pending, err)
	}
	if err := validateOwnedServiceClaim(options, confirmed); err != nil {
		t.Fatal(err)
	}
	raw, err := json.Marshal(confirmed)
	if err != nil {
		t.Fatal(err)
	}
	if err := state.db.Update(func(tx *bbolt.Tx) error {
		bucket := tx.Bucket([]byte(nodeStateLifecycleBucket))
		if bucket == nil || bucket.Get([]byte(nodeStateIntentKey)) != nil {
			return errors.New("独占采样目录包含未决启动")
		}
		return bucket.Put([]byte(nodeStateOwnedKey), raw)
	}); err != nil {
		t.Fatal(err)
	}
	_, pending, current, found, err = state.ReadCurrent()
	if err != nil || pending || !found || current != confirmed {
		t.Fatal("线性核对后的本地前代未真实持久化", err)
	}
}
