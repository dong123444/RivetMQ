package partition

import (
	"context"
	"encoding/binary"
	"errors"
	"reflect"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dong123444/RivetMQ/api/rivetmq/api/v1"
	"github.com/dong123444/RivetMQ/internal/apicontract"
	"github.com/dong123444/RivetMQ/internal/auth"
	"github.com/dong123444/RivetMQ/internal/logcodec"
	"github.com/dong123444/RivetMQ/internal/meta"
	"github.com/dong123444/RivetMQ/internal/queue"
	"github.com/dong123444/RivetMQ/internal/storage"
	"go.etcd.io/raft/v3/raftpb"
)

func openCapabilityControlTest(t *testing.T, hook storage.Hook) (context.Context, *Runner) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	t.Cleanup(cancel)
	r, err := Open(Options{DataDir: t.TempDir(), Identity: runnerIdentity([]uint64{1}, 1), ManualTicks: true, PlacementEpoch: 1, Hook: hook})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := r.Close(ctx); err != nil {
			t.Error(err)
		}
	})
	if err := r.Campaign(ctx); err != nil {
		t.Fatal(err)
	}
	return ctx, r
}

func TestServiceCapabilityControlRecovery(t *testing.T) {
	ctx, r := openCapabilityControlTest(t, nil)
	in := capabilityWALInput(r.identity)
	first, err := r.InstallServiceCapability(ctx, in)
	if err != nil || first.Code != queue.ServiceFenceApplied {
		t.Fatal(first.Code, err)
	}
	if again, err := r.InstallServiceCapability(ctx, in); err != nil || again.Code != queue.ServiceFenceAlreadyApplied || again.Record.InstalledPosition != first.Record.InstalledPosition {
		t.Fatal(again.Code, err)
	}
	newer := in
	newer.GrantPosition.Index++
	newer.GrantActionID = "grant-new"
	second, err := r.InstallServiceCapability(ctx, newer)
	if err != nil || second.Code != queue.ServiceFenceApplied {
		t.Fatal(second.Code, err)
	}
	if stale, err := r.InstallServiceCapability(ctx, in); err != nil || stale.Code != queue.ServiceFenceStale || stale.Record.Input != newer {
		t.Fatal(stale.Code, err)
	}
	opts := r.options
	if err := r.Close(ctx); err != nil {
		t.Fatal(err)
	}
	reopened, err := Open(opts)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close(ctx)
	if err := reopened.Campaign(ctx); err != nil {
		t.Fatal(err)
	}
	observed, err := reopened.ObserveServiceCapability(ctx, newer, [16]byte{4})
	if err != nil || !observed.Current || observed.Capability.InstalledPosition != second.Record.InstalledPosition {
		t.Fatal("WAL重开丢失在线能力", err)
	}
}

func TestServiceCapabilityBlockedObservation(t *testing.T) {
	for _, closeOwner := range []bool{false, true} {
		t.Run(map[bool]string{false: "changed", true: "close"}[closeOwner], func(t *testing.T) {
			var armed atomic.Bool
			entered, release := make(chan struct{}), make(chan struct{})
			ctx, r := openCapabilityControlTest(t, func(p storage.Point) error {
				if p == "after_service_capability_observation" && armed.Swap(false) {
					close(entered)
					<-release
				}
				return nil
			})
			released := false
			defer func() {
				if !released {
					close(release)
				}
			}()
			in := capabilityWALInput(r.identity)
			if _, err := r.InstallServiceCapability(ctx, in); err != nil {
				t.Fatal(err)
			}
			armed.Store(true)
			done := make(chan error, 1)
			go func() { _, err := r.ObserveServiceCapability(ctx, in, [16]byte{5}); done <- err }()
			select {
			case <-entered:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			if err := r.Tick(ctx); err != nil {
				t.Fatal("原生观察阻塞了owner", err)
			}
			if closeOwner {
				short, cancel := context.WithTimeout(ctx, 30*time.Millisecond)
				err := r.Close(short)
				cancel()
				if !errors.Is(err, context.DeadlineExceeded) || r.serviceReadCount() == 0 {
					t.Fatal("原生观察未退出就释放关闭", err)
				}
			} else {
				newer := in
				newer.GrantActionID = "blocked-new"
				newer.GrantPosition.Index++
				if _, err := r.InstallServiceCapability(ctx, newer); err != nil {
					t.Fatal(err)
				}
			}
			close(release)
			released = true
			select {
			case err := <-done:
				if err == nil {
					t.Fatal("释放了过时或关闭后的观察")
				}
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			if closeOwner {
				if err := r.Close(ctx); err != nil {
					t.Fatal(err)
				}
			}
		})
	}
}

func TestServiceCapabilityPendingAndNoQuorum(t *testing.T) {
	h := newHarness(t, []uint64{1, 2, 3})
	defer h.close(t)
	r := h.leader(t)
	if err := r.Read(h.ctx, func(queue.ReadView) error { r.options.PlacementEpoch = 1; return nil }); err != nil {
		t.Fatal(err)
	}
	for id := range h.nodes {
		if id != r.identity.ReplicaID {
			h.setLink(id, r.identity.ReplicaID, false)
			h.setLink(r.identity.ReplicaID, id, false)
		}
	}
	var pending []serviceCapabilityProposal
	var cancels []context.CancelFunc
	defer func() {
		for _, cancel := range cancels {
			cancel()
		}
	}()
	for i := 0; i < 8; i++ {
		ctx, cancel := context.WithCancel(h.ctx)
		cancels = append(cancels, cancel)
		in := capabilityWALInput(r.identity)
		seq := r.sequence.Add(1)
		data, err := logcodec.Encode(logcodec.Frame{Kind: logcodec.KindServiceCapability, Scope: r.identity.Scope, Origin: logcodec.Origin{ReplicaID: r.identity.ReplicaID, RunID: r.directory.RunID(), Sequence: seq}, ServiceCapability: &in})
		if err != nil {
			t.Fatal(err)
		}
		reply, err := r.call(ownerRequest{kind: requestServiceCapability, ctx: ctx, frame: data})
		if err != nil {
			t.Fatal(err)
		}
		pending = append(pending, reply.serviceCapabilityProposal)
	}
	for i := 0; i < 8; i++ {
		if _, err := serviceFenceSubmitForTest(t, h.ctx, r, serviceFenceInputForTest(uint64(i+1), byte(i+1))); err != nil {
			t.Fatal(err)
		}
	}
	cancels[0]()
	select {
	case out := <-pending[0].done:
		if !errors.Is(out.err, ErrUnknown) {
			t.Fatal(out.err)
		}
	case <-h.ctx.Done():
		t.Fatal(h.ctx.Err())
	}
	if _, err := serviceFenceSubmitForTest(t, h.ctx, r, serviceFenceInputForTest(19, 19)); !errors.Is(err, ErrNotAdmitted) {
		t.Fatal("取消错误释放共享控制额度", err)
	}
	short, cancel := context.WithTimeout(h.ctx, 60*time.Millisecond)
	defer cancel()
	observation := make(chan error, 1)
	go func() {
		_, err := r.ObserveServiceCapability(short, capabilityWALInput(r.identity), [16]byte{6})
		observation <- err
	}()
	for i := 0; i < 5; i++ {
		h.pump(t)
		time.Sleep(time.Millisecond)
	}
	if err := <-observation; !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal("无quorum仍给出观察", err)
	}
	r.runtime.disable(storage.FaultStopped)
	r.signalBatchCancel()
	for _, p := range pending[1:] {
		select {
		case out := <-p.done:
			if !errors.Is(out.err, ErrUnknown) {
				t.Fatal(out.err)
			}
		case <-h.ctx.Done():
			t.Fatal(h.ctx.Err())
		}
	}
}

func TestServiceCapabilityOnlineInstall(t *testing.T) {
	id := runnerIdentity([]uint64{1}, 1)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	r, err := Open(Options{DataDir: t.TempDir(), Identity: id, ManualTicks: true, PlacementEpoch: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close(ctx)
	if err := r.Campaign(ctx); err != nil {
		t.Fatal(err)
	}
	installer, ok := any(r).(interface {
		InstallServiceCapability(context.Context, queue.ServiceCapabilityInput) (storage.AppliedServiceCapability, error)
	})
	if !ok {
		t.Fatal("缺少在线capability受控安装入口")
	}
	in := capabilityWALInput(id)
	result, err := installer.InstallServiceCapability(ctx, in)
	if err != nil || result.Code != queue.ServiceFenceApplied || result.Record == nil || result.Record.Input != in {
		t.Fatal("真实owner未完成capability安装", result.Code, err)
	}
	if err := r.Read(ctx, func(queue.ReadView) error {
		caps, err := r.state.ServiceCapabilities()
		if err != nil {
			return err
		}
		if len(caps) != 1 || caps[0] != *result.Record {
			return errors.New("在线安装未产生真实持久授权")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func TestServiceCapabilityFreshObservation(t *testing.T) {
	id := runnerIdentity([]uint64{1}, 1)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	r, err := Open(Options{DataDir: t.TempDir(), Identity: id, ManualTicks: true, PlacementEpoch: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close(ctx)
	if err := r.Campaign(ctx); err != nil {
		t.Fatal(err)
	}
	observer, ok := any(r).(interface {
		ObserveServiceCapability(context.Context, queue.ServiceCapabilityInput, [16]byte) (ServiceCapabilityObservation, error)
	})
	if !ok {
		t.Fatal("缺少独立新ReadIndex的控制观察入口")
	}
	in := capabilityWALInput(id)
	missing, err := observer.ObserveServiceCapability(ctx, in, [16]byte{1})
	if err != nil || missing.Current || missing.Fence != nil || missing.Capability != nil || missing.Proof.ReadIndex == 0 {
		t.Fatal("查无必须是经quorum的明确事实", err)
	}
	applied, err := r.InstallServiceCapability(ctx, in)
	if err != nil {
		t.Fatal(err)
	}
	observed, err := observer.ObserveServiceCapability(ctx, in, [16]byte{2})
	if err != nil || !observed.Current || observed.Capability == nil || observed.Nonce != ([16]byte{2}) || observed.Proof.RequestID == missing.Proof.RequestID || observed.Proof.ReadIndex < applied.AppliedPosition.Index || observed.Proof.AppliedIndex != observed.State.Meta.AppliedIndex || observed.Proof.AppliedIndex < observed.Proof.ReadIndex || observed.Capability.Input != in {
		t.Fatal("安装后未取得新的实际quorum观察", err)
	}
}

func capabilityWALInput(id storage.Identity) queue.ServiceCapabilityInput {
	return queue.ServiceCapabilityInput{
		Fence:         queue.ServiceFenceInput{Token: queue.ServiceToken{ClusterUID: id.Scope.ClusterUID, MetaGroupUID: "meta", NodeUID: "node", Epoch: 1, BootID: [16]byte{1}, PublicKey: [32]byte{2}}, ClaimActionID: "claim-1", ClaimPosition: queue.Position{Index: 1}},
		GrantActionID: "grant-1", GrantPosition: queue.Position{Index: 3},
		Target: queue.ServiceTarget{ClusterUID: id.Scope.ClusterUID, MetaGroupUID: "meta", QueueUID: id.Scope.QueueUID, PartitionUID: id.Scope.PartitionUID, OwnerGroupUID: id.Scope.OwnerGroupUID, LifecycleEpoch: 1, PlacementEpoch: 1, PlacementDigest: [32]byte{3}},
	}
}

// partitionGateFixture只提供受信权限投影；真实Raft/WAL仍独立运行，TTL由auth专门用例验证。
func partitionGateFixture(t *testing.T, target queue.ServiceTarget, use meta.AuthorityUse) (*auth.Gate, auth.Session) {
	gate, session, _ := partitionGateProjectionFixture(t, target, use)
	return gate, session
}

func partitionGateProjectionFixture(t *testing.T, target queue.ServiceTarget, use meta.AuthorityUse, includeInspect ...bool) (*auth.Gate, auth.Session, func() error) {
	return partitionGateProjectionForNodeFixture(t, target, use, "node", includeInspect...)
}

func partitionGateProjectionForNodeFixture(t *testing.T, target queue.ServiceTarget, use meta.AuthorityUse, node meta.NodeUID, includeInspect ...bool) (*auth.Gate, auth.Session, func() error) {
	permissions := []meta.Permission{meta.PermissionQueueConsume, meta.PermissionQueuePublish}
	if len(includeInspect) == 0 || includeInspect[0] {
		permissions = []meta.Permission{meta.PermissionQueueConsume, meta.PermissionQueueInspect, meta.PermissionQueuePublish}
	}
	gate, session, proof := partitionAuthorityFixture(t, target, use, node, permissions)
	return gate, session, func() error {
		request, err := gate.BeginProof([]queue.QueueUID{target.QueueUID})
		if err != nil {
			return err
		}
		updated := proof
		updated.RequestID = request.ID()
		updated.ReadIndex, updated.CommitIndex, updated.AppliedIndex = 4, 4, 4
		updated.Snapshot = proof.Snapshot.Clone()
		updated.Snapshot.DataGrant = nil
		_, err = gate.Install(request, updated)
		return err
	}
}

func partitionAuthorityFixture(t *testing.T, target queue.ServiceTarget, use meta.AuthorityUse, node meta.NodeUID, permissions []meta.Permission) (*auth.Gate, auth.Session, auth.AuthorityProof) {
	t.Helper()
	identity := auth.InstanceIdentity{ClusterUID: meta.ClusterUID(target.ClusterUID), MetaGroupUID: meta.MetaGroupUID(target.MetaGroupUID), Use: use}
	identity.Instance = meta.ServiceInstanceID{NodeUID: node, ServiceEpoch: 1, BootID: [16]byte{1}}
	identity.PublicKey[0] = 2
	identity.Claim = meta.ServiceClaim{ClusterUID: identity.ClusterUID, MetaGroupUID: identity.MetaGroupUID, Instance: identity.Instance, PublicKey: identity.PublicKey, ActionID: "claim-1", Position: queue.Position{Index: 1}}
	proofTime := time.Unix(100, 0)
	gate, err := auth.NewGate(identity, auth.DefaultLimits(), func() time.Time { return proofTime })
	if err != nil {
		t.Fatal(err)
	}
	generated, err := auth.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	defer generated.Discard()
	resource := meta.Resource{Kind: meta.ResourceQueue, ClusterUID: identity.ClusterUID, QueueUID: target.QueueUID}
	role := meta.RoleRecord{ID: "writer", Revision: 1, Grants: make([]meta.Grant, 0, len(permissions))}
	for _, permission := range permissions {
		role.Grants = append(role.Grants, meta.Grant{Permission: permission, Resource: resource})
	}
	credential := meta.CredentialRecord{ID: meta.KeyID(generated.ID()), SecretHash: generated.Hash(), Principal: "writer", Roles: []meta.RoleID{"writer"}, Status: meta.CredentialActive, Revision: 1, SecurityEpoch: 1}
	securityDigest, err := meta.SecurityContentDigest([]meta.CredentialRecord{credential}, []meta.RoleRecord{role})
	if err != nil {
		t.Fatal(err)
	}
	snapshot := auth.Snapshot{
		Claim: identity.Claim, Use: use, ClusterUID: identity.ClusterUID,
		Security:    meta.SecurityState{Initialized: true, Epoch: 1, Digest: securityDigest},
		Credentials: []meta.CredentialRecord{credential}, Roles: []meta.RoleRecord{role},
		Instance:       meta.ServiceInstanceRecord{ClusterUID: identity.ClusterUID, ID: identity.Instance, PublicKey: identity.PublicKey, RegisteredPosition: queue.Position{Index: 2}},
		ServiceSession: &meta.ServiceSessionRecord{ClusterUID: identity.ClusterUID, NodeUID: node, Epoch: 1, Instance: identity.Instance, PublicKey: identity.PublicKey, Phase: meta.ServiceSessionClaimed, ClaimActionID: "claim-1", ClaimPosition: queue.Position{Index: 1}},
		Resources:      []auth.AuthResource{{QueueUID: target.QueueUID, Found: true, LifecycleEpoch: target.LifecycleEpoch, Mode: queue.ModeActive, OwnerGroups: []queue.OwnerGroupUID{target.OwnerGroupUID}, Bindings: []auth.OwnerBinding{{PartitionUID: target.PartitionUID, OwnerGroupUID: target.OwnerGroupUID}}}},
	}
	if use == meta.AuthorityData {
		grant := meta.ServiceDataGrant{Claim: identity.Claim, ActionID: "grant-1", Position: queue.Position{Index: 3}, SecurityEpoch: 1, SecurityDigest: securityDigest, Targets: []queue.ServiceTarget{target}}
		grant.Digest, err = meta.ServiceDataGrantDigest(grant)
		if err != nil {
			t.Fatal(err)
		}
		snapshot.DataGrant = &grant
	}
	request, err := gate.BeginProof([]queue.QueueUID{target.QueueUID})
	if err != nil {
		t.Fatal(err)
	}
	proof := auth.AuthorityProof{Claim: identity.Claim, Use: use, RequestID: request.ID(), ClusterUID: identity.ClusterUID, MetaGroupUID: identity.MetaGroupUID, ReplicaID: 1, RunID: [16]byte{1}, ReadIndex: 3, ObservedTerm: 1, CommitIndex: 3, AppliedIndex: 3, Snapshot: snapshot}
	if _, err = gate.Install(request, proof); err != nil {
		t.Fatal(err)
	}
	session, err := gate.Authenticate(generated.Reveal())
	if err != nil {
		t.Fatal(err)
	}
	return gate, session, proof
}

func TestServiceExecutionAllProposalPaths(t *testing.T) {
	id := runnerIdentity([]uint64{1}, 1)
	target := capabilityWALInput(id).Target
	gate, session := partitionGateFixture(t, target, meta.AuthorityData)
	ctx, r := openPartitionServiceRunner(t, id, target, gate, nil, nil)
	before, err := r.memory.LastIndex()
	if err != nil {
		t.Fatal(err)
	}
	for name, mutate := range map[string]func(*queue.ServiceTarget){
		"placement epoch":  func(v *queue.ServiceTarget) { v.PlacementEpoch++ },
		"placement digest": func(v *queue.ServiceTarget) { v.PlacementDigest[0]++ },
	} {
		t.Run(name, func(t *testing.T) {
			badTarget := target
			mutate(&badTarget)
			badContext, badRunner := openPartitionServiceRunner(t, id, badTarget, gate, nil, nil)
			badBefore, err := badRunner.memory.LastIndex()
			if err != nil {
				t.Fatal(err)
			}
			if _, err := badRunner.ProposeAuthorized(badContext, session, runnerPublish()); err == nil {
				t.Fatal("Gate授权目标之外的placement仍被owner接纳")
			}
			after, err := badRunner.memory.LastIndex()
			if err != nil || after != badBefore {
				t.Fatalf("错误placement产生了owner提议: before=%d after=%d err=%v", badBefore, after, err)
			}
		})
	}

	mgmtGate, mgmtSession := partitionGateFixture(t, target, meta.AuthorityManagement)
	mgmtContext, mgmtRunner := openPartitionServiceRunner(t, id, target, mgmtGate, nil, nil)
	mgmtBefore, err := mgmtRunner.memory.LastIndex()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := mgmtRunner.ProposeAuthorized(mgmtContext, mgmtSession, runnerPublish()); err == nil {
		t.Fatal("management Gate被允许签发DATA业务提议")
	}
	after, err := mgmtRunner.memory.LastIndex()
	if err != nil || after != mgmtBefore {
		t.Fatalf("management Gate产生了owner提议: before=%d after=%d err=%v", mgmtBefore, after, err)
	}

	forged := runnerPublish()
	forgedFrame, err := logcodec.Encode(logcodec.Frame{Kind: logcodec.KindCommand, Scope: id.Scope, Origin: logcodec.Origin{ReplicaID: id.ReplicaID, RunID: r.directory.RunID(), Sequence: r.sequence.Add(1)}, Command: &forged, ExecutionSource: capabilityWALSource(capabilityWALInput(id))})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := r.call(ownerRequest{kind: requestPropose, ctx: ctx, frame: forgedFrame, session: session, authorized: true}); err == nil {
		t.Fatal("调用者自带的已授权frame source进入owner")
	}
	after, err = r.memory.LastIndex()
	if err != nil || after != before {
		t.Fatalf("调用者source产生了owner提议: before=%d after=%d err=%v", before, after, err)
	}
	if r.Status().Fault != "" {
		t.Fatalf("拒绝调用者source使Runner故障: %s", r.Status().Fault)
	}
	if _, err := r.Propose(ctx, runnerPublish()); err == nil {
		t.Fatal("无服务来源的裸业务单命令被owner接纳")
	}
	if _, err := r.ProposeBatch(ctx, queue.BatchCommand{Kind: queue.CmdPublishBatch, QueueUID: "q", PartitionUID: "p", Publish: &queue.PublishBatchInput{Policy: queue.DefaultTaskPolicy(1), Envelopes: []queue.MessageEnvelope{{Metadata: queue.EnvelopeMetadata{MessageID: "unauthorized-batch"}, Body: []byte("x")}}}}); err == nil {
		t.Fatal("无服务来源的裸业务Batch被owner接纳")
	}
	claim, err := apicontract.NormalizeClaim(&apiv1.ClaimRequest{Target: &apiv1.QueueTarget{ClusterUid: "c", QueueUid: "q", PartitionUid: "p", PlacementEpoch: 1}, MaxMessages: 1, MaxResponseBytes: 4 << 20})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := r.Claim(ctx, claim); err == nil {
		t.Fatal("无服务来源的裸Claim被owner接纳")
	}
	after, err = r.memory.LastIndex()
	if err != nil || after != before || !r.Status().Enabled {
		t.Fatalf("裸业务写入产生副作用或关闭owner: before=%d after=%d enabled=%t err=%v", before, after, r.Status().Enabled, err)
	}
	single := runnerPublish()
	single.Publish.Envelope.Metadata.MessageID = "source-single"
	proposal, err := r.ProposeAuthorized(ctx, session, single)
	if err != nil {
		t.Fatal(err)
	}
	select {
	case outcome := <-proposal.Done:
		if outcome.Err != nil {
			t.Fatal(outcome.Err)
		}
		if outcome.Result.Code != queue.CodeApplied {
			t.Fatalf("单命令未应用: %+v", outcome.Result)
		}
	case <-ctx.Done():
		t.Fatal("authorized publish未完成")
	}
	assertLastServiceExecutionFrame(t, gate, session, r, target, logcodec.KindCommand)

	batch, err := r.ProposeBatchAuthorized(ctx, session, queue.BatchCommand{Kind: queue.CmdPublishBatch, QueueUID: "q", PartitionUID: "p", Publish: &queue.PublishBatchInput{
		Policy: queue.DefaultTaskPolicy(1), Envelopes: []queue.MessageEnvelope{{Metadata: queue.EnvelopeMetadata{MessageID: "source-batch-a"}, Body: []byte("a")}, {Metadata: queue.EnvelopeMetadata{MessageID: "source-batch-b"}, Body: []byte("b")}},
	}})
	if err != nil {
		t.Fatal(err)
	}
	select {
	case outcome := <-batch.Done:
		if outcome.Err != nil {
			t.Fatal(outcome.Err)
		}
		if len(outcome.Result.Items) != 2 {
			t.Fatalf("batch项数错误: %+v", outcome.Result)
		}
		for i, item := range outcome.Result.Items {
			if item.Code != queue.CodeApplied {
				t.Fatalf("batch item %d 未应用: %+v", i, item)
			}
		}
	case <-ctx.Done():
		t.Fatal("authorized batch未完成")
	}
	assertLastServiceExecutionFrame(t, gate, session, r, target, logcodec.KindBatch)

	var expectedTask queue.TaskRecord
	var expectedBody []byte
	if err := r.state.VisitTasks(func(task queue.TaskRecord, ref storage.BodyRef) error {
		if task.Metadata.MessageID == "m" {
			expectedTask = task
			expectedBody, err = r.body.Read(ref)
			return err
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if expectedTask.ID.Validate() != nil || len(expectedBody) == 0 {
		t.Fatal("缺少WAL实际应用的Claim候选任务")
	}
	outcome, err := r.ClaimAuthorized(ctx, session, claim)
	if err != nil || outcome.Empty || len(outcome.Deliveries) != 1 {
		t.Fatalf("authorized claim未成功释放一条投递: deliveries=%d empty=%t err=%v", len(outcome.Deliveries), outcome.Empty, err)
	}
	if deliveryResult := outcome.Deliveries[0].Result(); deliveryResult.Code != queue.CodeApplied {
		t.Fatalf("claim delivery未应用: %+v", deliveryResult)
	}
	if deliveryResult := outcome.Deliveries[0].Result(); deliveryResult.EntryID != expectedTask.ID {
		t.Fatalf("Claim交付与实际候选任务不符: got=%+v want=%+v", deliveryResult.EntryID, expectedTask.ID)
	}
	if body := outcome.Deliveries[0].Envelope().Body; !reflect.DeepEqual(body, expectedBody) {
		t.Fatalf("Claim正文与真实已发布任务不符: got=%q want=%q", body, expectedBody)
	}
	assertLastServiceExecutionFrame(t, gate, session, r, target, logcodec.KindClaimBatch)
}

func openPartitionServiceRunner(t *testing.T, id storage.Identity, target queue.ServiceTarget, gate *auth.Gate, limits *AdmissionLimits, budget *PublishBudget, hooks ...func(storage.Point) error) (context.Context, *Runner) {
	t.Helper()
	return openPartitionServiceRunnerWithTimeout(t, id, target, gate, limits, budget, 10*time.Second, hooks...)
}

// openPartitionServiceRunnerWithTimeout 允许用短预算验证恢复和业务检查的计时边界。
func openPartitionServiceRunnerWithTimeout(t *testing.T, id storage.Identity, target queue.ServiceTarget, gate *auth.Gate, limits *AdmissionLimits, budget *PublishBudget, timeout time.Duration, hooks ...func(storage.Point) error) (context.Context, *Runner) {
	t.Helper()
	root := t.TempDir()
	writeCapabilityWAL(t, root, id, true, false, false)
	var hook func(storage.Point) error
	if len(hooks) != 0 {
		hook = hooks[0]
	}
	r, err := Open(Options{DataDir: root, Identity: id, PlacementEpoch: target.PlacementEpoch, DataTarget: target, ManualTicks: true, AuthGate: gate, AdmissionLimits: limits, PublishBudget: budget, Hook: hook})
	if err != nil {
		t.Fatal(err)
	}
	// 同步恢复不使用此context；操作预算从Open成功后开始，避免慢建库提前耗尽。
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	t.Cleanup(cancel)
	t.Cleanup(func() {
		// 关闭仍等待真实退出，不能复用已经耗尽的业务检查context。
		closeCtx, stop := context.WithTimeout(context.Background(), timeout)
		defer stop()
		if err := r.Close(closeCtx); err != nil {
			t.Errorf("关闭测试owner失败: %v", err)
		}
	})
	if err := r.Campaign(ctx); err != nil {
		t.Fatal("测试夹具选举失败", err, ctx.Err())
	}
	deadline := time.Now().Add(2 * time.Second)
	for !r.Status().Ready && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if !r.Status().Ready {
		t.Fatal("RF1 owner未就绪")
	}
	policyRequest, err := r.BeginPolicy()
	if err != nil {
		t.Fatal(err)
	}
	if err := r.InstallPolicy(ctx, policyRequest, PolicyProof{Scope: policyRequest.Scope(), DefinitionRevision: 1, Policy: queue.DefaultTaskPolicy(1), MetaIndex: 3, RunID: policyRequest.RunID(), Term: policyRequest.Term(), LeaderSession: policyRequest.LeaderSession()}); err != nil {
		t.Fatal(err)
	}
	return ctx, r
}

// TestServiceFixtureSlowRecoveryKeepsOperationBudget 让原生恢复超过操作预算，
// 验证已耗时的同步恢复不会使后续选举、权限安装和真实关闭使用过期context。
func TestServiceFixtureSlowRecoveryKeepsOperationBudget(t *testing.T) {
	id := runnerIdentity([]uint64{1}, 1)
	target := capabilityWALInput(id).Target
	gate, _ := partitionGateFixture(t, target, meta.AuthorityData)
	var delayed atomic.Bool
	ctx, r := openPartitionServiceRunnerWithTimeout(t, id, target, gate, nil, nil, 2*time.Second, func(point storage.Point) error {
		if point == storage.BeforeDBCommit && delayed.CompareAndSwap(false, true) {
			time.Sleep(2200 * time.Millisecond)
		}
		return nil
	})
	if !delayed.Load() || ctx.Err() != nil || !r.Status().Ready {
		t.Fatal("慢恢复未保留真实就绪后的操作预算", delayed.Load(), ctx.Err(), r.Status().Ready)
	}
}

func TestServiceFixtureCleanupAfterOperationDeadline(t *testing.T) {
	id := runnerIdentity([]uint64{1}, 1)
	target := capabilityWALInput(id).Target
	gate, _ := partitionGateFixture(t, target, meta.AuthorityData)
	ctx, _ := openPartitionServiceRunnerWithTimeout(t, id, target, gate, nil, nil, time.Second)
	<-ctx.Done()
	// 注册的清理必须使用自己的有界context并确认真实退出。
}

func assertLastServiceExecutionFrame(t *testing.T, gate *auth.Gate, session auth.Session, r *Runner, target queue.ServiceTarget, kind logcodec.FrameKind) {
	t.Helper()
	last, err := r.memory.LastIndex()
	if err != nil {
		t.Fatal(err)
	}
	entries, err := r.memory.Entries(last, last+1, ^uint64(0))
	if err != nil || len(entries) != 1 {
		t.Fatalf("读取owner最终提交项失败: entries=%d err=%v", len(entries), err)
	}
	frame, err := logcodec.Decode(entries[0].Data)
	if err != nil {
		t.Fatal(err)
	}
	if frame.Kind != kind || frame.ExecutionSource == nil || frame.ExecutionSource.Service == nil {
		t.Fatalf("真实authorized owner日志未绑定Gate来源: kind=%v source=%+v", frame.Kind, frame.ExecutionSource)
	}
	if frame.ExecutionSource.Service.Target != target {
		t.Fatalf("owner来源target不完整或不匹配: %+v", frame.ExecutionSource.Service.Target)
	}
	expected, err := gate.DataExecution(session, target)
	if err != nil || *frame.ExecutionSource.Service != expected {
		t.Fatalf("owner来源与真实Gate执行授权不一致: actual=%+v expected=%+v err=%v", *frame.ExecutionSource.Service, expected, err)
	}
	if len(entries[0].Data) < 10 || binary.BigEndian.Uint16(entries[0].Data[8:10]) != 5 {
		t.Fatalf("owner source未使用固定v5帧: version=%d", binary.BigEndian.Uint16(entries[0].Data[8:10]))
	}
}

func TestAuthorizedSourceBudgetUsesActualV5FrameBytes(t *testing.T) {
	id := runnerIdentity([]uint64{1}, 1)
	target := capabilityWALInput(id).Target
	gate, session := partitionGateFixture(t, target, meta.AuthorityData)
	command := runnerPublish()
	command.Publish.Envelope.Metadata.MessageID = "budget-source"
	bare, err := logcodec.Encode(logcodec.Frame{Kind: logcodec.KindCommand, Scope: id.Scope, Origin: logcodec.Origin{ReplicaID: id.ReplicaID, RunID: [16]byte{1}, Sequence: 99}, Command: &command})
	if err != nil {
		t.Fatal(err)
	}
	execution, err := gate.DataExecution(session, target)
	if err != nil {
		t.Fatal(err)
	}
	withSource, err := logcodec.Encode(logcodec.Frame{Kind: logcodec.KindCommand, Scope: id.Scope, Origin: logcodec.Origin{ReplicaID: id.ReplicaID, RunID: [16]byte{1}, Sequence: 99}, Command: &command, ExecutionSource: &queue.DataExecutionSource{Service: &execution}})
	if err != nil {
		t.Fatal(err)
	}
	if len(withSource) <= len(bare) {
		t.Fatalf("来源帧未增加真实预算字节: bare=%d v5=%d", len(bare), len(withSource))
	}
	budget := NewPublishBudget()
	available := uint64(len(bare))
	if !budget.TryAcquire(maxNodePublishBytes - available) {
		t.Fatal("占用发布预算失败")
	}
	limits := PublicAdmissionLimits()
	ctx, r := openPartitionServiceRunner(t, id, target, gate, &limits, budget)
	before, err := r.memory.LastIndex()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := r.ProposeAuthorized(ctx, session, command); !errors.Is(err, ErrNotAdmitted) {
		t.Fatalf("按无来源旧帧字节接纳了超预算v5提议: %v", err)
	}
	after, err := r.memory.LastIndex()
	if err != nil || after != before || r.ResourceStatus().AdmissionRejectReason != AdmissionRejectNodePublishBytes || !r.Status().Enabled {
		t.Fatalf("带来源帧超预算未正常拒绝: before=%d after=%d reason=%v enabled=%t err=%v", before, after, r.ResourceStatus().AdmissionRejectReason, r.Status().Enabled, err)
	}
}

func capabilityWALSource(in queue.ServiceCapabilityInput) *queue.DataExecutionSource {
	return &queue.DataExecutionSource{Service: &queue.ServiceExecution{Token: in.Fence.Token, ClaimActionID: in.Fence.ClaimActionID, ClaimPosition: in.Fence.ClaimPosition, GrantActionID: in.GrantActionID, GrantPosition: in.GrantPosition, Target: in.Target}}
}

// 直接保存真实已提交WAL；不以内存Reducer或运行前临时安装替代恢复链路。
func writeCapabilityWAL(t *testing.T, root string, id storage.Identity, install, retire, legacy bool) []raftpb.Entry {
	t.Helper()
	directory, err := storage.OpenDirectory(root, id)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := directory.Close(); err != nil {
			t.Error(err)
		}
	}()
	wal, _, err := storage.OpenWAL(directory, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := wal.Close(); err != nil {
			t.Error(err)
		}
	}()
	change, err := (&raftpb.ConfChange{Type: raftpb.ConfChangeAddNode, NodeID: 1}).Marshal()
	if err != nil {
		t.Fatal(err)
	}
	entries := []raftpb.Entry{{Index: 1, Term: 1, Type: raftpb.EntryConfChange, Data: change}}
	appendFrame := func(f logcodec.Frame) {
		f.Scope = id.Scope
		if f.Kind != logcodec.KindGenesis {
			f.Origin = logcodec.Origin{ReplicaID: id.ReplicaID, RunID: [16]byte{1}, Sequence: uint64(len(entries))}
		}
		data, err := logcodec.Encode(f)
		if err != nil {
			t.Fatal(err)
		}
		entries = append(entries, raftpb.Entry{Index: uint64(len(entries) + 1), Term: 1, Data: data})
	}
	appendFrame(logcodec.Frame{Kind: logcodec.KindGenesis, Genesis: &logcodec.Genesis{Scope: id.Scope, InitialPeers: id.InitialPeers}})
	in := capabilityWALInput(id)
	if install {
		appendFrame(logcodec.Frame{Kind: logcodec.KindServiceCapability, ServiceCapability: &in})
	}
	command := runnerPublish()
	command.QueueUID, command.PartitionUID = id.Scope.QueueUID, id.Scope.PartitionUID
	source := capabilityWALSource(in)
	if legacy {
		source = nil
	}
	appendFrame(logcodec.Frame{Kind: logcodec.KindCommand, Command: &command, ExecutionSource: source})
	if retire {
		higher := in.Fence
		higher.Token.Epoch, higher.Token.BootID = 2, [16]byte{2}
		higher.ClaimActionID, higher.ClaimPosition = "claim-2", queue.Position{Index: 200}
		appendFrame(logcodec.Frame{Kind: logcodec.KindServiceFence, ServiceFence: &higher})
		command.Publish.Envelope.Metadata.MessageID = "old-authority-late-write"
		appendFrame(logcodec.Frame{Kind: logcodec.KindCommand, Command: &command, ExecutionSource: source})
	}
	if err := wal.Persist(raftpb.HardState{Term: 1, Vote: 1, Commit: uint64(len(entries))}, entries); err != nil {
		t.Fatal(err)
	}
	return entries
}

func TestServiceCapabilityWALRecoveryPreservesAuthority(t *testing.T) {
	for _, install := range []bool{true, false} {
		name := "uninstalled-grant"
		if install {
			name = "installed-then-fenced"
		}
		t.Run(name, func(t *testing.T) {
			root, id := t.TempDir(), runnerIdentity([]uint64{1}, 1)
			entries := writeCapabilityWAL(t, root, id, install, install, false)
			for run := 0; run < 2; run++ {
				res, err := recoverResources(root, id, nil, 10, 1)
				if err != nil {
					t.Fatalf("第%d次真实WAL恢复: %v", run, err)
				}
				func() {
					defer func() {
						if err := closeRecoveryResources(res); err != nil {
							t.Error(err)
						}
					}()
					meta, err := res.state.Meta()
					if err != nil || meta.AppliedIndex != uint64(len(entries)) {
						t.Fatal("拒绝结果未正确推进", meta, err)
					}
					caps, err := res.state.ServiceCapabilities()
					if err != nil {
						t.Fatal(err)
					}
					fences, err := res.state.ServiceFences()
					if err != nil {
						t.Fatal(err)
					}
					if install {
						if len(caps) != 1 || caps[0].InstalledPosition.Index != 3 || len(fences) != 1 || fences[0].Token.Epoch != 2 || fences[0].InstalledPosition.Index != 5 {
							t.Fatal("WAL丢失能力或较高围栏", caps, fences)
						}
					} else if len(caps) != 0 || len(fences) != 0 {
						t.Fatal("业务来源自行建立了授权", caps, fences)
					}
					count := 0
					if err := res.state.VisitTasks(func(task queue.TaskRecord, ref storage.BodyRef) error {
						count++
						body, err := res.body.Read(ref)
						if err != nil {
							return err
						}
						if !install || task.ID.Position.Index != 4 || string(body) != "abc" {
							return errors.New("恢复混入无授权或旧代消息")
						}
						return nil
					}); err != nil {
						t.Fatal(err)
					}
					want := 0
					if install {
						want = 1
					}
					if count != want {
						t.Fatalf("真实消息数=%d want=%d", count, want)
					}
				}()
			}
		})
	}
}

func TestServiceCapabilityRecoveryRejectsUnversionedBusiness(t *testing.T) {
	root, id := t.TempDir(), runnerIdentity([]uint64{1}, 1)
	entries := writeCapabilityWAL(t, root, id, false, false, true)
	res, err := recoverResources(root, id, nil, 10, 1)
	if err == nil {
		_ = closeRecoveryResources(res)
		t.Fatal("裸业务日志不应被静默拒绝后当成功恢复")
	}
	var fault *storage.Fault
	if !errors.As(err, &fault) || fault.Code != storage.FaultUnsupported {
		t.Fatalf("未返回明确不支持诊断: %v", err)
	}
	// 失败路径必须释放目录，保留所有已提交原始条目，不自动迁移或丢弃。
	directory, err := storage.OpenDirectory(root, id)
	if err != nil {
		t.Fatal(err)
	}
	defer directory.Close()
	wal, log, err := storage.OpenWAL(directory, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer wal.Close()
	if log.HardState.Commit != uint64(len(entries)) || !reflect.DeepEqual(log.Entries, entries) {
		t.Fatal("失败恢复改写或丢失权威WAL")
	}
}
